package ua.edu.transfer.account.messaging;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Ті самі пакетні сценарії в режимі відкладених зарахувань: пачка не блокує рахунків отримувачів, порядок замків
 * (рахунки відправників, потім резерви) лишається сталим; контроль без попереднього блокування так само дає deadlock.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DEFERRED", "app.saga.batch.max-distinct-accounts=0"})
@Testcontainers
class AccountBatchDeferredIntegrationTest extends AccountBatchIntegrationTest {
}
