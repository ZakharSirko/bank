package ua.edu.transfer.account.messaging;

import org.springframework.boot.test.context.SpringBootTest;

/** The tests of {@link BatchedLookupsIntegrationTest} on the old path: a lookup per booking, a DEL per eviction. */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT", "app.saga.batch.max-distinct-accounts=0",
        "app.saga.batch.counterparty-prefetch=false", "app.cache.batched-evictions=false"})
class BatchedLookupsOldPathIntegrationTest extends BatchedLookupsIntegrationTest {

    @Override
    boolean batched() {
        return false;
    }
}
