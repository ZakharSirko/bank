package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.account.config.CreditTransitKafkaConfig;
import ua.edu.transfer.account.outbox.AccountEventPayload;
import ua.edu.transfer.account.outbox.OutboxService;
import ua.edu.transfer.account.service.AccountDirectory;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.List;

/**
 * Sharding on: keeps the account directory of every shard ({@link AccountDirectory}) up to date from account.events.
 * Its own consumer group, so every event reaches it once (whichever replica) and is applied to all shards, one
 * transaction per shard per batch. Retried without limit while a shard is down; the upsert is idempotent.
 */
@Component
public class AccountDirectoryListener {

    private static final Logger log = LoggerFactory.getLogger(AccountDirectoryListener.class);

    private final AccountDirectory directory;
    private final ObjectMapper mapper;
    private final Shards shards;
    private final TransactionTemplate tx;

    public AccountDirectoryListener(AccountDirectory directory, ObjectMapper mapper, Shards shards,
                                    PlatformTransactionManager transactionManager) {
        this.directory = directory;
        this.mapper = mapper;
        this.shards = shards;
        this.tx = new TransactionTemplate(transactionManager);
    }

    @KafkaListener(topics = OutboxService.ACCOUNT_EVENTS_TOPIC, groupId = "account-directory",
            containerFactory = CreditTransitKafkaConfig.PERSISTENT_BATCH_FACTORY,
            autoStartup = "${app.sharding.directory-listener.enabled:${app.sharding.enabled:false}}",
            concurrency = "${app.kafka.listener-concurrency.directory:${spring.kafka.listener.concurrency:8}}")
    public void onAccountEvents(List<ConsumerRecord<String, String>> records) {
        List<AccountEventPayload> events = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                AccountEventPayload event = mapper.readValue(record.value(), AccountEventPayload.class);
                if (event.id() != null && event.occurredAt() != null && event.currency() != null && event.status() != null) {
                    events.add(event);
                }
            } catch (JsonProcessingException exception) {
                log.warn("Unreadable account event {}-{}@{} skipped: {}", record.topic(), record.partition(), record.offset(),
                        exception.getOriginalMessage());
            }
        }
        if (events.isEmpty()) {
            return;
        }
        // every shard gets the batch even when one of them fails; the batch is then retried (the upsert is idempotent),
        // so a shard that is down does not keep the directory of the others behind
        RuntimeException firstFailure = null;
        for (int shard = 0; shard < shards.count(); shard++) {
            try {
                shards.run(shard, () -> tx.executeWithoutResult(status -> events.forEach(directory::apply)));
            } catch (RuntimeException exception) {
                log.warn("Account directory of shard {} not updated, will retry: {}", shard, exception.toString());
                firstFailure = firstFailure == null ? exception : firstFailure;
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }
}
