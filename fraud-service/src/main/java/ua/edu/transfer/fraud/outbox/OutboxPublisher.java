package ua.edu.transfer.fraud.outbox;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Publisher outbox. Семантика at-least-once: якщо відправка вдалась, а commit у БД ні, повідомлення піде вдруге.
 * Одержувачі дедуплікують за eventId / commandId.
 * <ul>
 *   <li><b>Коли:</b> одразу після коміту транзакції, що записала подію ({@link OutboxEnqueued}), і за таймером як запасний
 *       шлях (події інших інстансів, пропущені пробудження).</li>
 *   <li><b>Як:</b> пачку надсилаємо асинхронно (продюсер збирає записи в спільні запити до брокера) і чекаємо підтвердження
 *       всіх; повна пачка - одразу наступна, без паузи.</li>
 *   <li><b>Порядок:</b> один потік публікації на інстанс і advisory-lock на всі інстанси, тож записи йдуть у Kafka в порядку
 *       id; ідемпотентний продюсер не переставляє їх у партиції. Опублікованими позначаємо лише неперервний префікс
 *       підтверджених: після першої помилки решта пачки піде знову (дублікат, але не перестановка).</li>
 * </ul>
 */
@Component
@ConditionalOnProperty(name = "outbox.publisher.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final OutboxTracing tracing;
    private final TransactionTemplate tx;
    private final int batchSize;
    private final int maxBatchesPerRun;
    private final Duration ackTimeout;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "outbox-publisher");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean scheduled = new AtomicBoolean();
    /** Відкладені пробудження: події зі штучною затримкою рішення стають доступними лише через delay. */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "outbox-publisher-timer");
        t.setDaemon(true);
        return t;
    });

    public OutboxPublisher(OutboxEventRepository repository, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager,
                           @Value("${outbox.publisher.batch-size:100}") int batchSize,
                           @Value("${outbox.publisher.max-batches-per-run:50}") int maxBatchesPerRun,
                           @Value("${outbox.publisher.ack-timeout:10s}") Duration ackTimeout) {
        this.repository = repository;
        this.kafka = kafka;
        this.tracing = tracing;
        this.tx = new TransactionTemplate(transactionManager);
        this.batchSize = batchSize;
        this.maxBatchesPerRun = maxBatchesPerRun;
        this.ackTimeout = ackTimeout;
    }

    /** Будить publisher; кілька пробуджень поспіль зливаються в один прохід. */
    public void wakeUp() {
        if (scheduled.compareAndSet(false, true)) {
            try {
                worker.execute(this::drain);
            } catch (RejectedExecutionException e) {
                scheduled.set(false); // зупинка застосунку
            }
        }
    }

    @TransactionalEventListener
    public void onEnqueued(OutboxEnqueued event) {
        if (event.delay().isZero()) {
            wakeUp();
        } else {
            try {
                timer.schedule(this::wakeUp, event.delay().toMillis(), TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                // зупинка застосунку
            }
        }
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:500}")
    public void poll() {
        wakeUp();
    }

    /** Публікує, доки є повні пачки (не більше maxBatchesPerRun поспіль, далі - новий прохід). */
    void drain() {
        scheduled.set(false); // події, закомічені під час цього проходу, запустять наступний
        try {
            for (int i = 0; i < maxBatchesPerRun; i++) {
                if (publishBatch() < batchSize) {
                    return;
                }
            }
            wakeUp();
        } catch (RuntimeException e) {
            log.warn("Outbox publishing failed, will retry: {}", e.toString());
        }
    }

    /** Одна пачка в одній транзакції. Повертає кількість опублікованих подій (0 - нічого або інший інстанс публікує). */
    int publishBatch() {
        Integer published = tx.execute(status -> {
            if (!repository.tryPublisherLock()) {
                return 0;
            }
            List<OutboxEvent> batch = repository.lockNextBatch(batchSize);
            List<CompletableFuture<SendResult<String, String>>> acks = new ArrayList<>(batch.size());
            for (OutboxEvent event : batch) {
                acks.add(send(event));
            }
            return markAcknowledgedPrefix(batch, acks);
        });
        return published == null ? 0 : published;
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxEvent event) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.getTopic(), event.getMessageKey(), event.getPayload());
        record.headers().add("eventId", event.getEventId().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("eventType", event.getEventType().getBytes(StandardCharsets.UTF_8));
        try {
            return tracing.inTrace(event.getTraceparent(), event.getEventType(), () -> kafka.send(record));
        } catch (RuntimeException e) { // продюсер не прийняв запис (метадані недоступні довше max.block.ms тощо)
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Позначає опублікованими події до першої непідтвердженої; повертає їх кількість. */
    private int markAcknowledgedPrefix(List<OutboxEvent> batch, List<CompletableFuture<SendResult<String, String>>> acks) {
        long deadline = System.nanoTime() + ackTimeout.toNanos();
        Instant now = Instant.now();
        for (int i = 0; i < batch.size(); i++) {
            try {
                acks.get(i).get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                batch.get(i).markPublished(now);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return i;
            } catch (ExecutionException | TimeoutException e) {
                log.warn("Outbox event {} not published, will retry: {}", batch.get(i).getEventId(), e.toString());
                return i;
            }
        }
        return batch.size();
    }

    @Scheduled(cron = "0 0 * * * *")
    @Transactional
    public void purgePublished() {
        int deleted = repository.deletePublishedBefore(Instant.now().minus(7, ChronoUnit.DAYS));
        if (deleted > 0) {
            log.info("Purged {} published outbox events", deleted);
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        timer.shutdownNow();
        worker.shutdown();
        worker.awaitTermination(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
