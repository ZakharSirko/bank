package ua.edu.transfer.account.messaging;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Ті самі пакетні сценарії з бюджетом рахунків 2 (app.saga.batch.max-distinct-accounts): пачка ділиться на під-пачки -
 * окремі транзакції, - а результат (порядок відповідей, баланси, статуси резервів, ідемпотентність, отруйний запис)
 * той самий.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT", "app.saga.batch.max-distinct-accounts=2"})
@Testcontainers
class AccountBatchBudgetIntegrationTest extends AccountBatchIntegrationTest {

    /** Рахунки записів: 3×резерв, розрахунок і зняття - {S, B1}; резерв T3 - S; зарахування T3 - B2 (третій рахунок). */
    @Override
    int expectedTransactionsOfTheMixedBatch() {
        return 2;
    }
}
