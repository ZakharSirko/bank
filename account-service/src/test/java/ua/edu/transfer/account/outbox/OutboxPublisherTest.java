package ua.edu.transfer.account.outbox;

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPublisherTest {

    private final OutboxEventRepository repository = mock(OutboxEventRepository.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
    private final List<ProducerRecord<String, String>> sent = new ArrayList<>();
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        when(repository.tryPublisherLock(anyInt())).thenReturn(true);
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        OutboxTracing tracing = new OutboxTracing(beans.getBeanProvider(Tracer.class), beans.getBeanProvider(Propagator.class));
        publisher = new OutboxPublisher(repository, kafka, tracing, txManager, 3, 10, Duration.ofSeconds(2), 1);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        publisher.stop();
    }

    @Test
    void sendsTheWholeBatchBeforeWaitingAndMarksEveryAcknowledgedEvent() {
        List<OutboxEvent> batch = events(3);
        when(repository.lockNextBatch(3, 1, 0)).thenReturn(batch);
        CompletableFuture<SendResult<String, String>> first = new CompletableFuture<>();
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            sent.add(inv.getArgument(0));
            // перше підтвердження приходить лише тоді, коли надіслано всю пачку: якби publisher чекав кожен запис
            // окремо, він не дочекався б першого (таймаут) і нічого не опублікував би
            if (sent.size() == 3) {
                first.complete(null);
            }
            return sent.size() == 1 ? first : CompletableFuture.completedFuture(null);
        });

        assertThat(publisher.publishBatch(0)).isEqualTo(3);
        assertThat(sent).extracting(ProducerRecord::key).containsExactly("k0", "k1", "k2");
        assertThat(batch).allMatch(e -> e.getPublishedAt() != null);
    }

    @Test
    void afterAFailedSendOnlyThePrefixIsMarkedSoOrderIsNotBroken() {
        List<OutboxEvent> batch = events(3);
        when(repository.lockNextBatch(3, 1, 0)).thenReturn(batch);
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThat(publisher.publishBatch(0)).isEqualTo(1);
        assertThat(batch.get(0).getPublishedAt()).isNotNull();
        // третя подія підтверджена, але лишається неопублікованою: піде знову після другої (дублікат, не перестановка)
        assertThat(batch.get(1).getPublishedAt()).isNull();
        assertThat(batch.get(2).getPublishedAt()).isNull();
    }

    @Test
    void anotherInstanceHoldsThePublisherLock_nothingIsRead() {
        when(repository.tryPublisherLock(anyInt())).thenReturn(false);

        assertThat(publisher.publishBatch(0)).isZero();
        verify(repository, never()).lockNextBatch(anyInt(), anyInt(), anyInt());
    }

    @Test
    void drainTakesFullBatchesBackToBackUntilAPartialOne() {
        when(repository.lockNextBatch(3, 1, 0)).thenReturn(events(3), events(3), events(1));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.drain(0);

        verify(repository, times(3)).lockNextBatch(3, 1, 0);
        verify(kafka, times(7)).send(any(ProducerRecord.class));
    }

    @Test
    void wakeUpAfterCommitPublishesWithoutWaitingForThePoll() {
        when(repository.lockNextBatch(3, 1, 0)).thenReturn(events(1), List.of());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.onEnqueued(OutboxEnqueued.INSTANCE);

        verify(kafka, timeout(2000)).send(any(ProducerRecord.class));
    }

    @Test
    void delayedReply_wakesThePublisherOnlyWhenTheEventBecomesAvailable() {
        when(repository.lockNextBatch(3, 1, 0)).thenReturn(events(1), List.of());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.onEnqueued(new OutboxEnqueued(Duration.ofMillis(300)));

        verify(kafka, after(150).never()).send(any(ProducerRecord.class));   // ще не час
        verify(kafka, timeout(2000)).send(any(ProducerRecord.class));        // прокинувся через затримку
    }

    private static List<OutboxEvent> events(int n) {
        List<OutboxEvent> events = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            events.add(new OutboxEvent(UUID.randomUUID(), "Account", "k" + i, "Test", "t", "{}", Instant.now()));
        }
        return events;
    }
}
