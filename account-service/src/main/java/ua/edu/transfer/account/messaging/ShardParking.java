package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.sharding.Shards;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Sharding on: a saga record whose shard is unreachable (breaker open, no connection) is parked in
 * {@code <topic>.shard-retry} instead of failing its batch. The batch commits, so the consumer thread goes on with the
 * other shards' records instead of waiting in the error handler's backoff (which held up every partition of the
 * thread). A listener per retry topic applies the parked records with unlimited backoff once the shard is back; the
 * steps are idempotent (processed_messages), so a record parked after a partial attempt is applied once.
 * <p>
 * Order: a key's parked records keep their order in the retry topic (same key, same partition), but may be applied
 * after later records of the same key that arrived once the shard was back. Saga steps do not depend on that order:
 * one transfer's commands are sequential (the orchestrator waits for each reply), and the reservation guards
 * (tombstone, lock, credit claim) already resolve a late reserve, release or credit.
 */
@Component
public class ShardParking {

    public static final String RETRY_SUFFIX = ".shard-retry";

    private final KafkaTemplate<String, String> kafka;
    private final boolean enabled;
    private final Duration sendTimeout;

    public ShardParking(KafkaTemplate<String, String> kafka, Shards shards,
                        @Value("${app.sharding.park-unreachable:true}") boolean park,
                        @Value("${app.sharding.park-send-timeout:10s}") Duration sendTimeout) {
        this.kafka = kafka;
        this.enabled = shards.enabled() && park;
        this.sendTimeout = sendTimeout;
    }

    /** For the main listeners: null without sharding (a failure is reported as before). */
    public BatchProcessing.Parking parking() {
        return enabled ? this::park : null;
    }

    private void park(ConsumerRecord<String, String> record) throws Exception {
        String topic = record.topic().endsWith(RETRY_SUFFIX) ? record.topic() : record.topic() + RETRY_SUFFIX;
        ProducerRecord<String, String> parked = new ProducerRecord<>(topic, record.key(), record.value());
        for (Header header : record.headers()) {
            parked.headers().add(header);
        }
        // acknowledged before the batch commits: a parked record is never lost
        kafka.send(parked).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
