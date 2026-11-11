package ua.edu.transfer.common.outbox;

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
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxPublisherTest {

    /** Minimal outbox row: what the publisher needs from a service's entity. */
    static final class Message implements OutboxMessage {
        private static long nextId = 1;
        final long id = nextId++;
        final UUID eventId = UUID.randomUUID();
        final String key;
        Instant publishedAt;

        Message(String key) {
            this.key = key;
        }

        @Override public UUID getEventId() { return eventId; }
        @Override public String getEventType() { return "Test"; }
        @Override public String getTopic() { return "t"; }
        @Override public String getKey() { return key; }
        @Override public String getPayload() { return "{}"; }
        @Override public String getTraceparent() { return null; }
        @Override public Long getId() { return id; }
    }

    /** Messages of the current batch, so the store mock can mark the ones it is given (as the UPDATE by id does). */
    private final List<Message> current = new ArrayList<>();

    private final OutboxStore store = mock(OutboxStore.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
    private final List<ProducerRecord<String, String>> sent = new ArrayList<>();
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
        when(store.tryPublisherLock(anyInt())).thenReturn(true);
        when(store.markPublished(anyCollection(), any())).thenAnswer(invocation -> {
            Collection<Long> ids = invocation.getArgument(0);
            current.stream().filter(message -> ids.contains(message.id))
                    .forEach(message -> message.publishedAt = invocation.getArgument(1));
            return ids.size();
        });
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        OutboxTracing tracing = new OutboxTracing(beans.getBeanProvider(Tracer.class), beans.getBeanProvider(Propagator.class));
        publisher = new OutboxPublisher(store, kafka, tracing, txManager, 3, 10, Duration.ofSeconds(2), 1);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        publisher.stop();
    }

    @Test
    void sendsTheWholeBatchBeforeWaitingAndMarksEveryAcknowledgedEvent() {
        List<Message> batch = messages(3);
        doReturn(batch).when(store).lockNextBatch(3, 1, 0);
        CompletableFuture<SendResult<String, String>> first = new CompletableFuture<>();
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            sent.add(inv.getArgument(0));
            // the first ack only arrives once the whole batch was sent: a publisher waiting for each record in turn
            // would time out on the first one and publish nothing
            if (sent.size() == 3) {
                first.complete(null);
            }
            return sent.size() == 1 ? first : CompletableFuture.completedFuture(null);
        });

        assertThat(publisher.publishBatch(0)).isEqualTo(3);
        assertThat(sent).extracting(ProducerRecord::key).containsExactly("k0", "k1", "k2");
        assertThat(batch).allMatch(message -> message.publishedAt != null);
        // one UPDATE for the whole acknowledged batch, by id
        verify(store, times(1)).markPublished(eq(List.of(batch.get(0).id, batch.get(1).id, batch.get(2).id)), any());
    }

    @Test
    void afterAFailedSendOnlyThePrefixIsMarkedSoOrderIsNotBroken() {
        List<Message> batch = messages(3);
        doReturn(batch).when(store).lockNextBatch(3, 1, 0);
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThat(publisher.publishBatch(0)).isEqualTo(1);
        verify(store, times(1)).markPublished(eq(List.of(batch.get(0).id)), any());
        assertThat(batch.get(0).publishedAt).isNotNull();
        // the third one was acked but stays unpublished: it goes again after the second (a duplicate, not a reordering)
        assertThat(batch.get(1).publishedAt).isNull();
        assertThat(batch.get(2).publishedAt).isNull();
    }

    @Test
    void anotherInstanceHoldsThePublisherLock_nothingIsRead() {
        when(store.tryPublisherLock(anyInt())).thenReturn(false);

        assertThat(publisher.publishBatch(0)).isZero();
        verify(store, never()).lockNextBatch(anyInt(), anyInt(), anyInt());
    }

    /**
     * Several instances: the lane was busy (another instance publishing, possibly having read it before our commit), so
     * the pass looks again shortly by itself instead of leaving the message to the next poll.
     */
    @Test
    void laneHeldByAnotherInstance_isRetriedShortlyWithoutWaitingForThePoll() {
        when(store.tryPublisherLock(anyInt())).thenReturn(false, false, true);
        doReturn(messages(1), List.of()).when(store).lockNextBatch(3, 1, 0);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.drain(0);

        verify(kafka, timeout(2000)).send(any(ProducerRecord.class));
        verify(store, atLeast(3)).tryPublisherLock(0);
    }

    @Test
    void drainTakesFullBatchesBackToBackUntilAPartialOne() {
        doReturn(messages(3), messages(3), messages(1)).when(store).lockNextBatch(3, 1, 0);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.drain(0);

        verify(store, times(3)).lockNextBatch(3, 1, 0);
        verify(kafka, times(7)).send(any(ProducerRecord.class));
    }

    @Test
    void wakeUpAfterCommitPublishesWithoutWaitingForThePoll() {
        doReturn(messages(1), List.of()).when(store).lockNextBatch(3, 1, 0);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.onEnqueued(OutboxEnqueued.INSTANCE);

        verify(kafka, timeout(2000)).send(any(ProducerRecord.class));
    }

    @Test
    void delayedMessage_wakesThePublisherOnlyWhenItBecomesAvailable() {
        doReturn(messages(1), List.of()).when(store).lockNextBatch(3, 1, 0);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        publisher.onEnqueued(new OutboxEnqueued(Duration.ofMillis(300)));

        verify(kafka, after(150).never()).send(any(ProducerRecord.class));   // not yet
        verify(kafka, timeout(2000)).send(any(ProducerRecord.class));        // woken by the delay
    }

    @Test
    void purgeDeletesRowsPublishedBeforeTheRetention() {
        when(store.deletePublishedBefore(any(), anyInt())).thenReturn(5);
        Instant before = Instant.now().minus(Duration.ofDays(7));

        assertThat(publisher.purgePublished()).isEqualTo(5);

        verify(store).deletePublishedBefore(org.mockito.ArgumentMatchers.argThat(
                cutoff -> !cutoff.isBefore(before) && cutoff.isBefore(before.plusSeconds(5))), eq(10_000));
    }

    /** Many old rows: chunk after chunk, each its own transaction, until a chunk comes back short. */
    @Test
    void purgeRunsInChunks_eachInItsOwnTransaction() {
        when(store.deletePublishedBefore(any(), eq(10_000))).thenReturn(10_000, 10_000, 4_321);

        assertThat(publisher.purgePublished()).isEqualTo(24_321);

        verify(store, times(3)).deletePublishedBefore(any(), eq(10_000));
        verify(txManager, times(3)).getTransaction(any());
    }

    /** After a failed send the batch's later sends are waited for, so the retry cannot overtake one still in flight. */
    @Test
    void afterAFailedSend_theRestOfTheBatchIsWaitedFor_beforeReturning() {
        List<Message> batch = messages(3);
        doReturn(batch).when(store).lockNextBatch(3, 1, 0);
        CompletableFuture<SendResult<String, String>> late = new CompletableFuture<>();
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")))
                .thenReturn(late);
        CompletableFuture.runAsync(() -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            late.complete(null);                          // the third send still lands after the second failed
        });

        assertThat(publisher.publishBatch(0)).isEqualTo(1);
        assertThat(late).as("returned only after every send of the batch finished").isDone();
        verify(store, times(1)).markPublished(eq(List.of(batch.get(0).id)), any());
    }

    private List<Message> messages(int count) {
        List<Message> messages = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            messages.add(new Message("k" + index));
        }
        current.addAll(messages);
        return messages;
    }
}
