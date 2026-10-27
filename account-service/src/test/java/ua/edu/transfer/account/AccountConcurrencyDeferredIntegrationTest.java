package ua.edu.transfer.account;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The same races between steps of one transfer (credit vs release, settlement vs release) with deferred credits:
 * the credit does not lock the beneficiary, mutual exclusion comes from the reservation lock.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DEFERRED"})
@Testcontainers
class AccountConcurrencyDeferredIntegrationTest extends AccountConcurrencyIntegrationTest {
}
