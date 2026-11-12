package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.config.CreditTransitKafkaConfig;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.common.messaging.PoisonRecordException;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.BatchRowLocks;
import ua.edu.transfer.account.saga.CommandResult;
import ua.edu.transfer.account.saga.CommandRouting;
import ua.edu.transfer.account.saga.CrossShardCredit;

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Saga command consumer, at-least-once: batch offsets commit after the method returns, and redelivery is safe because of
 * processed_messages (deduplication by commandId). A batch (up to max-poll-records) is one transaction
 * ({@link BatchProcessing}) with its accounts and reservations locked up front.
 */
@Component
public class AccountCommandListener {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;
    private final BatchRowLocks locks;
    private final CommandRouting routing;
    private final CrossShardCredit crossShardCredit;
    private final ShardParking parking;

    public AccountCommandListener(AccountCommandHandler handler, ObjectMapper mapper, Validator validator,
                                  BatchProcessing batch, BatchRowLocks locks, CommandRouting routing,
                                  CrossShardCredit crossShardCredit, ShardParking parking) {
        this.handler = handler;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
        this.locks = locks;
        this.routing = routing;
        this.crossShardCredit = crossShardCredit;
        this.parking = parking;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}",
            concurrency = "${app.kafka.listener-concurrency.commands:${spring.kafka.listener.concurrency:8}}")
    public void onCommands(List<ConsumerRecord<String, String>> records) {
        process(records, parking.parking());
    }

    /** Sharding: commands parked while their shard was unreachable ({@link ShardParking}); retried until it is back. */
    @KafkaListener(topics = "${app.kafka.topics.account-commands}" + ShardParking.RETRY_SUFFIX,
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            autoStartup = "#{${app.sharding.enabled:false} and ${app.kafka.saga-listener.enabled:true}}",
            concurrency = "${app.kafka.listener-concurrency.parked:2}")
    public void onParkedCommands(List<ConsumerRecord<String, String>> records) {
        process(records, null);
    }

    private void process(List<ConsumerRecord<String, String>> records, BatchProcessing.Parking parkUnreachable) {
        ParsedRecords<AccountCommand> parsed = new ParsedRecords<>(mapper, AccountCommand.class); // each record once
        Map<ConsumerRecord<String, String>, RuntimeException> unroutable = new IdentityHashMap<>();
        batch.process(records, record -> shardOf(parsed, record, unroutable), record -> accountsOf(parsed, record),
                part -> lockRows(parsed, part), record -> {
                    RuntimeException routing = unroutable.get(record);
                    if (routing != null) {
                        throw new PoisonRecordException("Command cannot be routed to a shard", routing);
                    }
                    onCommand(parsed, record);
                },
                (credits, claimed) -> onCrossShardCredits(parsed, credits, claimed), claimWithSenderGroup(parsed),
                parkUnreachable);
    }

    /**
     * The shard the command runs in (sharding). A record that does not parse goes to shard 0, where it is rejected as
     * poison; so does one that parses but cannot be routed (e.g. no account id): remembered here, it is then refused
     * as a {@link PoisonRecordException} instead of being run against shard 0's data.
     */
    private int shardOf(ParsedRecords<AccountCommand> parsed, ConsumerRecord<String, String> record,
                        Map<ConsumerRecord<String, String>, RuntimeException> unroutable) {
        return parsed.get(record).map(command -> {
            try {
                return routing.shardOf(command);
            } catch (RuntimeException exception) {
                unroutable.put(record, exception);
                return 0;
            }
        }).orElse(0);
    }

    /** Accounts the record will lock (sub-batch budget); empty for a record that does not parse. */
    private Collection<UUID> accountsOf(ParsedRecords<AccountCommand> parsed, ConsumerRecord<String, String> record) {
        return parsed.get(record).<Collection<UUID>>map(locks::accountsOf).orElse(List.of());
    }

    void lockRows(List<ConsumerRecord<String, String>> records) {
        lockRows(new ParsedRecords<>(mapper, AccountCommand.class), records);
    }

    /** Rows of all commands in the batch, up front; unparseable records are skipped here (onCommand rejects them). */
    private void lockRows(ParsedRecords<AccountCommand> parsed, List<ConsumerRecord<String, String>> records) {
        List<AccountCommand> commands = new ArrayList<>(records.size());
        // a poison record is skipped: the batch rolls back on it and is retried record by record
        records.forEach(record -> parsed.get(record).ifPresent(commands::add));
        locks.lockFor(commands);
    }

    /** The claim of a cross-shard credit commits with the batch's transaction of the sender's shard, if any. */
    private BatchProcessing.MultiShardFirstStep claimWithSenderGroup(ParsedRecords<AccountCommand> parsed) {
        return new BatchProcessing.MultiShardFirstStep() {
            @Override
            public int shardOf(ConsumerRecord<String, String> record) {
                return parsed.get(record).map(routing::senderShardOf).orElse(BatchProcessing.MULTI_SHARD);
            }

            @Override
            public boolean run(ConsumerRecord<String, String> record) throws JsonProcessingException {
                AccountCommand command = parsed.require(record);
                return validator.validate(command).isEmpty()
                        && crossShardCredit.claimInTransaction(command, AccountCommandHandler.Channel.ORCHESTRATION);
            }
        };
    }

    /** Credits of the batch whose beneficiary is in another shard than the sender, together (sharding). */
    private void onCrossShardCredits(ParsedRecords<AccountCommand> parsed, List<ConsumerRecord<String, String>> records,
                                     List<Boolean> claimed) throws JsonProcessingException {
        List<AccountCommand> credits = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            AccountCommand command = parsed.require(record);
            Set<ConstraintViolation<AccountCommand>> violations = validator.validate(command);
            if (!violations.isEmpty()) {
                throw new ConstraintViolationException(violations); // the group falls back to one by one
            }
            credits.add(command);
        }
        crossShardCredit.creditAll(credits, AccountCommandHandler.Channel.ORCHESTRATION, claimed);
    }

    void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
        onCommand(new ParsedRecords<>(mapper, AccountCommand.class), record);
    }

    private void onCommand(ParsedRecords<AccountCommand> parsed, ConsumerRecord<String, String> record)
            throws JsonProcessingException {
        AccountCommand command = parsed.require(record);

        Set<ConstraintViolation<AccountCommand>> violations = validator.validate(command);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }

        CommandResult result = routing.crossShard(command)
                ? crossShardCredit.credit(command, AccountCommandHandler.Channel.ORCHESTRATION)
                : handler.handle(command);
        log.debug("{} {} (partition={}, offset={}) -> {}", command.commandType(), command.commandId(),
                record.partition(), record.offset(), result);
    }
}
