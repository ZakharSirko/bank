package ua.edu.transfer.transfers.outbox;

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
 *   <li><b>Коли:</b> одразу після коміту транзакції, що записала подію ({@link OutboxEnqueued}; якщо подію можна публікувати
 *       лише пізніше - через її затримку), і за таймером як запасний шлях (події інших інстансів, пропущені пробудження).</li>
 *   <li><b>Як:</b> пачку надсилаємо асинхронно (продюсер збирає записи в спільні запити до брокера) і чекаємо підтвердження
 *       всіх; повна пачка - одразу наступна, без паузи.</li>
 *   <li><b>Смуги:</b> події розкладено на {@code lanes} смуг за hash(ключ) mod lanes (PostgreSQL hashtext). Смуги
 *       публікуються паралельно, кожна - одним потоком на інстанс і під власним advisory-lock на всі інстанси. Усі події
 *       одного ключа потрапляють в одну смугу, тож ідуть у Kafka в порядку id; ідемпотентний продюсер не переставляє їх у
 *       партиції. Опублікованими позначаємо лише неперервний префікс підтверджених: після першої помилки решта пачки піде
 *       знову (дублікат, але не перестановка).</li>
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
    private final List<Lane> lanes = new ArrayList<>();
    /** Відкладені пробудження: події зі штучною затримкою стають доступними лише через delay. */
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "outbox-publisher-timer");
        t.setDaemon(true);
        return t;
    });

    /** Смуга публікації: власний потік і власний прапорець «прохід уже заплановано». */
    private static final class Lane {
        final int id;
        final ExecutorService worker;
        final AtomicBoolean scheduled = new AtomicBoolean();

        Lane(int id) {
            this.id = id;
            this.worker = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "outbox-publisher-" + id);
                t.setDaemon(true);
                return t;
            });
        }
    }

    public OutboxPublisher(OutboxEventRepository repository, KafkaTemplate<String, String> kafka, OutboxTracing tracing,
                           PlatformTransactionManager transactionManager,
                           @Value("${outbox.publisher.batch-size:100}") int batchSize,
                           @Value("${outbox.publisher.max-batches-per-run:50}") int maxBatchesPerRun,
                           @Value("${outbox.publisher.ack-timeout:10s}") Duration ackTimeout,
                           @Value("${outbox.publisher.lanes:4}") int lanes) {
        this.repository = repository;
        this.kafka = kafka;
        this.tracing = tracing;
        this.tx = new TransactionTemplate(transactionManager);
        this.batchSize = batchSize;
        this.maxBatchesPerRun = maxBatchesPerRun;
        this.ackTimeout = ackTimeout;
        for (int i = 0; i < Math.max(1, lanes); i++) {
            this.lanes.add(new Lane(i));
        }
    }

    /** Будить усі смуги; кілька пробуджень поспіль зливаються в один прохід кожної смуги. */
    public void wakeUp() {
        lanes.forEach(this::wake);
    }

    private void wake(Lane lane) {
        if (lane.scheduled.compareAndSet(false, true)) {
            try {
                lane.worker.execute(() -> drain(lane.id));
            } catch (RejectedExecutionException e) {
                lane.scheduled.set(false); // зупинка застосунку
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

    /** Публікує смугу, доки є повні пачки (не більше maxBatchesPerRun поспіль, далі - новий прохід). */
    void drain(int laneId) {
        Lane lane = lanes.get(laneId);
        lane.scheduled.set(false); // події, закомічені під час цього проходу, запустять наступний
        try {
            for (int i = 0; i < maxBatchesPerRun; i++) {
                if (publishBatch(laneId) < batchSize) {
                    return;
                }
            }
            wake(lane);
        } catch (RuntimeException e) {
            log.warn("Outbox publishing (lane {}) failed, will retry: {}", laneId, e.toString());
        }
    }

    /** Одна пачка смуги в одній транзакції. Повертає кількість опублікованих подій (0 - нічого або інший інстанс публікує). */
    int publishBatch(int lane) {
        Integer published = tx.execute(status -> {
            if (!repository.tryPublisherLock(lane)) {
                return 0;
            }
            List<OutboxEvent> batch = repository.lockNextBatch(batchSize, lanes.size(), lane);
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
        for (Lane lane : lanes) {
            lane.worker.shutdown();
        }
        for (Lane lane : lanes) {
            lane.worker.awaitTermination(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
