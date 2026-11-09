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

    public CreditTransitListener(CreditReceiver receiver, ObjectMapper mapper, Validator validator, BatchProcessing batch,
                                 AccountRepository accounts, Shards shards,
                                 @Value("${app.credits.mode:DIRECT}") CreditMode creditMode) {
        this.receiver = receiver;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
        this.accounts = accounts;
        this.shards = shards;
        this.creditMode = creditMode;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-credits}",
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onCredits(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::shardOf, this::accountsOf, this::lockRows, this::onCredit);
    }

    int shardOf(ConsumerRecord<String, String> record) {
        UUID account = account(record);
        return account == null ? 0 : shards.of(account);
    }

    /** DIRECT credits lock the credited account; DEFERRED ones lock nothing. */
    Collection<UUID> accountsOf(ConsumerRecord<String, String> record) {
        UUID account = account(record);
        return creditMode == CreditMode.DIRECT && account != null ? Set.of(account) : List.of();
    }

    void lockRows(List<ConsumerRecord<String, String>> records) {
        List<UUID> ids = new ArrayList<>();
        records.forEach(record -> ids.addAll(accountsOf(record)));
        if (!ids.isEmpty()) {
            accounts.lockAllInIdOrder(ids);
        }
    }

    void onCredit(ConsumerRecord<String, String> record) throws JsonProcessingException {
        CreditMessage message = mapper.readValue(record.value(), CreditMessage.class);
        Set<ConstraintViolation<CreditMessage>> violations = validator.validate(message);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }
        receiver.receive(message);
    }

    private UUID account(ConsumerRecord<String, String> record) {
        try {
            return mapper.readValue(record.value(), CreditMessage.class).accountId();
        } catch (JsonProcessingException | RuntimeException exception) {
            return null;
        }
    }
}
