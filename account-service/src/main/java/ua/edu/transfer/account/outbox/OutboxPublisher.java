package ua.edu.transfer.account.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Polling publisher. Семантика at-least-once: якщо відправка вдалась, а commit у БД ні,
 * подія піде вдруге. Споживачі дедуплікують за eventId.
 */
@Component
@ConditionalOnProperty(name = "outbox.publisher.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxTracing tracing;
    private final int batchSize;

    public OutboxPublisher(OutboxEventRepository repository, KafkaTemplate<String, String> kafka,
                           OutboxTracing tracing, @Value("${outbox.publisher.batch-size:100}") int batchSize) {
        this.repository = repository;
        this.kafka = kafka;
        this.tracing = tracing;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:500}")
    @Transactional
    public void publishPending() {
        List<OutboxEvent> batch = repository.lockNextBatch(batchSize);
        for (OutboxEvent event : batch) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(event.getTopic(), event.getAggregateId(), event.getPayload());
            record.headers().add("eventId", event.getEventId().toString().getBytes(StandardCharsets.UTF_8));
            record.headers().add("eventType", event.getEventType().getBytes(StandardCharsets.UTF_8));
            try {
                tracing.inTrace(event.getTraceparent(), event.getEventType(), () -> kafka.send(record))
                        .get(10, TimeUnit.SECONDS); // чекаємо підтвердження брокера (acks=all)
                event.markPublished(Instant.now());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException e) {
                // Зупиняємось на першій помилці, щоб не порушити порядок подій одного рахунку.
                log.warn("Outbox event {} not published, will retry: {}", event.getEventId(), e.toString());
                return; // транзакція комітить уже опубліковані
            }
        }
    }

    @Scheduled(cron = "0 0 * * * *")
    @Transactional
    public void purgePublished() {
        int deleted = repository.deletePublishedBefore(Instant.now().minus(7, ChronoUnit.DAYS));
        if (deleted > 0) {
            log.info("Purged {} published outbox events", deleted);
        }
    }
}