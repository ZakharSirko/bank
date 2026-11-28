package ua.edu.transfer.account.messaging;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * The same batch scenarios with an account budget of 2 (app.saga.batch.max-distinct-accounts): the batch is split into
 * sub-batches, each its own transaction, and the result (reply order, balances, reservation states, idempotency, poison
 * record) is the same.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT", "app.saga.batch.max-distinct-accounts=2"})
@Testcontainers
class AccountBatchBudgetIntegrationTest extends AccountBatchIntegrationTest {

    /** Accounts per record: 3x reserve, settle and release {S, B1}; reserve T3 S; credit T3 B2 (a third account). */
    @Override
    int expectedTransactionsOfTheMixedBatch() {
        return 2;
    }
}
