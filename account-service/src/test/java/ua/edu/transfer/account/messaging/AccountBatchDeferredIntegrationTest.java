package ua.edu.transfer.account.messaging;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The same batch scenarios with deferred credits: the batch does not lock beneficiary accounts, the lock order (sender
 * accounts, then reservations) stays stable; the control without up-front locking still deadlocks.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DEFERRED", "app.saga.batch.max-distinct-accounts=0",
        // folding only when a test calls it: a scheduled pass holding an account would make foldAll skip it (SKIP LOCKED)
        "app.credits.fold-interval-ms=3600000"})
@Testcontainers
class AccountBatchDeferredIntegrationTest extends AccountBatchIntegrationTest {
}
