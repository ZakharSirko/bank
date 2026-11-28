package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.config.CreditTransitKafkaConfig;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.BatchRowLocks;
import ua.edu.transfer.account.saga.ChoreographyEvent;
import ua.edu.transfer.account.saga.CommandRouting;
import ua.edu.transfer.account.saga.CrossShardCredit;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * v2 (choreography): account-service decides its next step from the event of the previous one.
 * <pre>
 *   FraudApproved / ReviewApproved -> reserve the sender's funds
 *   FundsReserved                  -> credit the beneficiary
 *   Credited                       -> debit the sender's reservation
 *   CreditFailed                   -> compensation: release the reservation
 * </pre>
 * The step runs through the same {@link AccountCommandHandler} (same safeguards) and its result is published as an event.
 * The commandId is derived from the event id, so a redelivery is processed once. A batch of events is one transaction
 * ({@link BatchProcessing}) with accounts and reservations locked up front.
 */
@Component
public class ChoreographyListener {

    private static final Logger log = LoggerFactory.getLogger(ChoreographyListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final BatchProcessing batch;
    private final BatchRowLocks locks;
    private final CommandRouting routing;
    private final CrossShardCredit crossShardCredit;
    private final ShardParking parking;

    public ChoreographyListener(AccountCommandHandler handler, ObjectMapper mapper, BatchProcessing batch,
                                BatchRowLocks locks, CommandRouting routing, CrossShardCredit crossShardCredit,
                                ShardParking parking) {
        this.handler = handler;
        this.mapper = mapper;
        this.batch = batch;
        this.locks = locks;
        this.routing = routing;
        this.crossShardCredit = crossShardCredit;
        this.parking = parking;
    }

    @KafkaListener(topics = "${app.kafka.topics.choreography}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}",
            concurrency = "${app.kafka.listener-concurrency.choreography:${spring.kafka.listener.concurrency:8}}")
    public void onEvents(List<ConsumerRecord<String, String>> records) {
        process(records, parking.parking());
    }

    /** Sharding: events parked while the shard of their step was unreachable ({@link ShardParking}). */
    @KafkaListener(topics = "${app.kafka.topics.choreography}" + ShardParking.RETRY_SUFFIX,
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            autoStartup = "#{${app.sharding.enabled:false} and ${app.kafka.saga-listener.enabled:true}}",
            concurrency = "${app.kafka.listener-concurrency.parked:2}")
    public void onParkedEvents(List<ConsumerRecord<String, String>> records) {
        process(records, null);
    }

    private void process(List<ConsumerRecord<String, String>> records, BatchProcessing.Parking parkUnreachable) {
        ParsedRecords<ChoreographyEvent> parsed = new ParsedRecords<>(mapper, ChoreographyEvent.class); // each record once
        batch.process(records, record -> shardOf(parsed, record), record -> accountsOf(parsed, record),
                part -> lockRows(parsed, part), record -> onEvent(parsed, record),
                (credits, claimed) -> onCrossShardCredits(parsed, credits, claimed), claimWithSenderGroup(parsed),
                parkUnreachable);
    }

    /** The step of a parsed event that is ours and complete; empty otherwise (not ours, incomplete, unparseable). */
    private static Optional<AccountCommand> step(ParsedRecords<ChoreographyEvent> parsed, ConsumerRecord<String, String> record) {
        return parsed.get(record).filter(ChoreographyListener::complete).flatMap(ChoreographyListener::command);
    }

    /** The shard of the event's step (sharding); shard 0 when it is not ours or does not parse. */
    private int shardOf(ParsedRecords<ChoreographyEvent> parsed, ConsumerRecord<String, String> record) {
        return step(parsed, record).map(routing::shardOf).orElse(0);
    }

    /** Accounts the event's step will lock (sub-batch budget); empty when the event is not ours or does not parse. */
    private Collection<UUID> accountsOf(ParsedRecords<ChoreographyEvent> parsed, ConsumerRecord<String, String> record) {
        return step(parsed, record).<Collection<UUID>>map(locks::accountsOf).orElse(List.of());
    }

    /**
     * Rows of the batch's steps, up front; unparseable or incomplete events are skipped here (onEvent rejects them).
     */
    private void lockRows(ParsedRecords<ChoreographyEvent> parsed, List<ConsumerRecord<String, String>> records) {
        List<AccountCommand> commands = new ArrayList<>(records.size());
        records.forEach(record -> step(parsed, record).ifPresent(commands::add));
        locks.lockFor(commands);
    }

    /** The claim of a cross-shard credit commits with the batch's transaction of the sender's shard, if any. */
    private BatchProcessing.MultiShardFirstStep claimWithSenderGroup(ParsedRecords<ChoreographyEvent> parsed) {
        return new BatchProcessing.MultiShardFirstStep() {
            @Override
            public int shardOf(ConsumerRecord<String, String> record) {
                return step(parsed, record).map(routing::senderShardOf).orElse(BatchProcessing.MULTI_SHARD);
            }

            @Override
            public boolean run(ConsumerRecord<String, String> record) {
                Optional<AccountCommand> credit = step(parsed, record);
                return credit.isPresent()
                        && crossShardCredit.claimInTransaction(credit.get(), AccountCommandHandler.Channel.CHOREOGRAPHY);
            }
        };
    }

    /** FundsReserved events whose credit spans two shards (sharding), together. */
    private void onCrossShardCredits(ParsedRecords<ChoreographyEvent> parsed, List<ConsumerRecord<String, String>> records,
                                     List<Boolean> claimed) throws JsonProcessingException {
        List<AccountCommand> credits = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            ChoreographyEvent event = parsed.require(record);
            if (!complete(event)) {
                throw new IllegalArgumentException("Incomplete choreography event " + event.eventType());
            }
            credits.add(command(event).orElseThrow());
        }
        crossShardCredit.creditAll(credits, AccountCommandHandler.Channel.CHOREOGRAPHY, claimed);
    }

    void onEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        onEvent(new ParsedRecords<>(mapper, ChoreographyEvent.class), record);
    }

    private void onEvent(ParsedRecords<ChoreographyEvent> parsed, ConsumerRecord<String, String> record)
            throws JsonProcessingException {
        ChoreographyEvent event = parsed.require(record);
        if (commandType(event).isEmpty()) {
            return; // not our step
        }
        if (!complete(event)) {
            throw new IllegalArgumentException("Incomplete choreography event " + event.eventType()); // -> DLT
        }
        AccountCommand command = command(event).orElseThrow();
        var result = routing.crossShard(command)
                ? crossShardCredit.credit(command, AccountCommandHandler.Channel.CHOREOGRAPHY)
                : handler.handle(command, AccountCommandHandler.Channel.CHOREOGRAPHY);
        log.debug("Choreography {} -> {} for transfer {}: {}", event.eventType(), command.commandType(), event.transferId(), result);
    }

    /** The account step an event asks for, or empty when it is not account-service's (package-private: contract test). */
    static Optional<String> commandType(ChoreographyEvent event) {
        return Optional.ofNullable(switch (String.valueOf(event.eventType())) {
            case "FraudApproved", "ReviewApproved" -> "ReserveFunds";
            case "FundsReserved" -> "CreditBeneficiary";
            case "Credited" -> "ConfirmDebit";
            case "CreditFailed", "ReleaseRequested" -> "ReleaseFunds"; // ReleaseRequested: operator rollback (v2)
            default -> null;
        });
    }

    private static boolean complete(ChoreographyEvent event) {
        return event.eventId() != null && event.transferId() != null && event.amount() != null && event.sourceAccountId() != null;
    }

    private static Optional<AccountCommand> command(ChoreographyEvent event) {
        return commandType(event).map(commandType -> {
            UUID accountId = commandType.equals("CreditBeneficiary") ? event.destinationAccountId() : event.sourceAccountId();
            return new AccountCommand(
                    UUID.nameUUIDFromBytes((event.eventId() + ":" + commandType).getBytes(StandardCharsets.UTF_8)),
                    commandType, event.transferId(), accountId, event.sourceAccountId(), event.destinationAccountId(),
                    new AccountCommand.Amount(event.amount().value(), event.amount().currency()), 0,
                            event.occurredAt(), event.initiatorId());
        });
    }
}
