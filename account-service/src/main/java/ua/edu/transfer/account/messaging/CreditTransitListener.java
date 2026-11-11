package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.config.CreditTransitKafkaConfig;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.saga.CreditMessage;
import ua.edu.transfer.account.saga.CreditMode;
import ua.edu.transfer.account.saga.CreditReceiver;
import ua.edu.transfer.account.service.Counterparties;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * account.credits: credits of asynchronously settled v3 transfers and their returns ({@link CreditReceiver}). A batch is
 * processed like saga commands ({@link BatchProcessing}): grouped by the shard of the credited account, one transaction
 * per sub-batch. Retried without limit (the money is in transit until it is booked).
 */
@Component
public class CreditTransitListener {

    private final CreditReceiver receiver;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;
    private final AccountRepository accounts;
    private final Shards shards;
    private final CreditMode creditMode;
    private final ShardParking parking;
    private final Counterparties counterparties;

    public CreditTransitListener(CreditReceiver receiver, ObjectMapper mapper, Validator validator, BatchProcessing batch,
                                 AccountRepository accounts, Shards shards,
                                 @Value("${app.credits.mode:DIRECT}") CreditMode creditMode, ShardParking parking,
                                 Counterparties counterparties) {
        this.receiver = receiver;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
        this.accounts = accounts;
        this.shards = shards;
        this.creditMode = creditMode;
        this.parking = parking;
        this.counterparties = counterparties;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-credits}",
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            // account.credits carries v3 credits settled asynchronously: only with ASYNC_CREDIT or sharding (a credit to
            // another shard); in the default mode the topic stays empty and its consumers would only poll
            autoStartup = "#{${app.kafka.saga-listener.enabled:true} and ('${app.saga.settle-mode:ATOMIC}' == 'ASYNC_CREDIT'"
                    + " or ${app.sharding.enabled:false})}",
            concurrency = "${app.kafka.listener-concurrency.credits:${spring.kafka.listener.concurrency:8}}")
    public void onCredits(List<ConsumerRecord<String, String>> records) {
        process(records, parking.parking());
    }

    /** Sharding: credits parked while the credited account's shard was unreachable ({@link ShardParking}). */
    @KafkaListener(topics = "${app.kafka.topics.account-credits}" + ShardParking.RETRY_SUFFIX,
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            autoStartup = "#{${app.sharding.enabled:false} and ${app.kafka.saga-listener.enabled:true}}",
            concurrency = "${app.kafka.listener-concurrency.parked:1}")
    public void onParkedCredits(List<ConsumerRecord<String, String>> records) {
        process(records, null);
    }

    private void process(List<ConsumerRecord<String, String>> records, BatchProcessing.Parking parkUnreachable) {
        ParsedRecords<CreditMessage> parsed = new ParsedRecords<>(mapper, CreditMessage.class); // each record once
        batch.process(records, record -> shardOf(parsed, record), record -> accountsOf(parsed, record),
                part -> lockRows(parsed, part), record -> onCredit(parsed, record), null, null, parkUnreachable);
    }

    private int shardOf(ParsedRecords<CreditMessage> parsed, ConsumerRecord<String, String> record) {
        UUID account = account(parsed, record);
        return account == null ? 0 : shards.of(account);
    }

    /** DIRECT credits lock the credited account; DEFERRED ones lock nothing. */
    private Collection<UUID> accountsOf(ParsedRecords<CreditMessage> parsed, ConsumerRecord<String, String> record) {
        UUID account = account(parsed, record);
        return creditMode == CreditMode.DIRECT && account != null ? Set.of(account) : List.of();
    }

    private void lockRows(ParsedRecords<CreditMessage> parsed, List<ConsumerRecord<String, String>> records) {
        List<UUID> ids = new ArrayList<>();
        records.forEach(record -> ids.addAll(accountsOf(parsed, record)));
        if (!ids.isEmpty()) {
            accounts.lockAllInIdOrder(ids);
        }
        // the other side of each credit, for its history event (app.saga.batch.counterparty-prefetch)
        List<UUID> parties = new ArrayList<>();
        records.forEach(record -> parsed.get(record).ifPresent(message -> parties.add(message.counterpartyAccountId())));
        counterparties.prefetch(parties);
    }

    private void onCredit(ParsedRecords<CreditMessage> parsed, ConsumerRecord<String, String> record)
            throws JsonProcessingException {
        CreditMessage message = parsed.require(record);
        Set<ConstraintViolation<CreditMessage>> violations = validator.validate(message);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }
        receiver.receive(message);
    }

    private static UUID account(ParsedRecords<CreditMessage> parsed, ConsumerRecord<String, String> record) {
        return parsed.get(record).map(CreditMessage::accountId).orElse(null);
    }
}
