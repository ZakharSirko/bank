package ua.edu.transfer.transfers.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ua.edu.transfer.transfers.domain.CurrencyCode;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.repository.TransferRepository;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two batches from different topics (fraud.events and account.replies are consumed by different threads) with replies
 * for the same transfers. In v3 the fraud check and the reservation run in parallel, so replies of one transfer really do
 * arrive on both topics at once. A batch is one transaction, and if it locked transfer rows in record order, batches
 * [T1, T2] and [T2, T1] would deadlock: after deadlock_timeout (1 s) PostgreSQL rolls one back and it is retried record
 * by record.
 */
@SpringBootTest(properties = {
        "outbox.publisher.enabled=false",
        "transfer.saga.scanner.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false"})
@Testcontainers
class BatchLockOrderIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    BatchProcessing batch;
    @Autowired
    TransferRepository transfers;

    @Test
    void batchesWithTheSameTransfersInOppositeOrder_doNotDeadlock() throws Exception {
        UUID t1 = transfer();
        UUID t2 = transfer();
        AtomicInteger handled = new AtomicInteger();
        CountDownLatch bothHoldTheirFirstRow = new CountDownLatch(2);
        BatchProcessing.RecordHandler handler = record -> {
            transfers.lockById(UUID.fromString(record.key()));          // as in TransferSagaService.handle
            handled.incrementAndGet();
            if (record.offset() == 0) {
                bothHoldTheirFirstRow.countDown();
                bothHoldTheirFirstRow.await(1500, TimeUnit.MILLISECONDS);
            }
        };

        CompletableFuture<Void> fraudEvents = CompletableFuture.runAsync(
                () -> batch.process(List.of(record("fraud.events", 0, t1), record("fraud.events", 1, t2)), handler));
        CompletableFuture<Void> accountReplies = CompletableFuture.runAsync(
                () -> batch.process(List.of(record("account.replies", 0, t2), record("account.replies", 1, t1)), handler));
        fraudEvents.get(20, TimeUnit.SECONDS);
        accountReplies.get(20, TimeUnit.SECONDS);

        // each record processed exactly once: no batch rolled back or was retried record by record
        assertThat(handled).hasValue(4);
    }

    private UUID transfer() {
        Instant now = Instant.now();
        return transfers.save(Transfer.create(UUID.randomUUID(), UUID.randomUUID().toString(), UUID.randomUUID(),
                UUID.randomUUID(), new BigDecimal("10.00"), CurrencyCode.UAH, null, now, null)).getId();
    }

    private static ConsumerRecord<String, String> record(String topic, long offset, UUID transferId) {
        return new ConsumerRecord<>(topic, 0, offset, transferId.toString(), "{}");
    }
}
