package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.config.TopicProperties;
import ua.edu.transfer.account.sharding.Shards;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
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

    /** Topics whose parked records are saga steps the orchestrator waits for (it gets a StepDelayed hint). */
    private final Set<String> sagaTopics;
    private final String replyTopic;
    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafka;
    private final boolean enabled;
    private final Duration sendTimeout;

    public ShardParking(KafkaTemplate<String, String> kafka, Shards shards, boolean park, Duration sendTimeout) {
        this(kafka, shards, park, sendTimeout, null, null);
    }

    @Autowired
    public ShardParking(KafkaTemplate<String, String> kafka, Shards shards,
                        @Value("${app.sharding.park-unreachable:true}") boolean park,
                        @Value("${app.sharding.park-send-timeout:10s}") Duration sendTimeout,
                        ObjectMapper mapper, TopicProperties topics) {
        this.kafka = kafka;
        this.enabled = shards.enabled() && park;
        this.sendTimeout = sendTimeout;
        this.mapper = mapper;
        this.replyTopic = topics == null ? null : topics.accountReplies();
        this.sagaTopics = topics == null ? Set.of() : Set.of(topics.accountCommands(), topics.choreography());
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
        if (sagaTopics.contains(record.topic())) {
            hintDelayed(record);
        }
    }

    /**
     * The step waits for its shard: StepDelayed (reason SHARD_UNAVAILABLE) on account.replies tells the orchestrator to
     * push its step timeout back without counting an attempt, so a saga is not escalated to an operator while the shard
     * is merely down. Best effort (sent straight to Kafka, not via the outbox, which lives in the unreachable database):
     * a lost hint only means the usual retries.
     */
    private void hintDelayed(ConsumerRecord<String, String> record) {
        try {
            JsonNode step = mapper.readTree(record.value());
            String transferId = step.path("transferId").asText(null);
            if (transferId == null) {
                return;
            }
            ObjectNode hint = mapper.createObjectNode();
            hint.put("eventId", UUID.randomUUID().toString());
            hint.put("eventType", ua.edu.transfer.account.saga.SagaReplyType.STEP_DELAYED.wireName());
            hint.put("transferId", transferId);
            hint.put("reason", "SHARD_UNAVAILABLE");
            hint.put("occurredAt", Instant.now().toString());
            kafka.send(new ProducerRecord<>(replyTopic, transferId, mapper.writeValueAsString(hint)));
        } catch (Exception exception) {
            // a hint only: the orchestrator's retries still cover the step
        }
    }
}
