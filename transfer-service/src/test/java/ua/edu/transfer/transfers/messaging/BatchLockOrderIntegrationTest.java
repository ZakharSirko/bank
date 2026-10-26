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
 * Дві пачки з різних топіків (fraud.events і account.replies споживають різні потоки) з відповідями тих самих переказів.
 * У v3 перевірка антифроду і резерв ідуть паралельно, тож відповіді одного переказу справді приходять в обидва топіки
 * одночасно. Пачка - одна транзакція, і якщо вона блокує рядки переказів у порядку записів, пачки [T1, T2] і [T2, T1]
 * взаємоблокуються: PostgreSQL через deadlock_timeout (1 с) відкочує одну з них, і та повторюється поодинці.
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
        BatchProcessing.RecordHandler handler = r -> {
            transfers.lockById(UUID.fromString(r.key()));          // як TransferSagaService.handle
            handled.incrementAndGet();
            if (r.offset() == 0) {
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

        // кожен запис оброблено рівно раз: жодна пачка не відкотилася і не повторювалась поодинці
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
