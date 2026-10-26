package ua.edu.transfer.account;

import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Ті самі гонки кроків одного переказу (зарахування проти зняття резерву, розрахунок проти зняття резерву) у режимі
 * відкладених зарахувань: зарахування не блокує рахунок отримувача, взаємовиключність дає замок резерву.
 */
@SpringBootTest(properties = {"outbox.publisher.enabled=false", "spring.kafka.admin.auto-create=false",
        "app.kafka.saga-listener.enabled=false", "app.credits.mode=DEFERRED"})
@Testcontainers
class AccountConcurrencyDeferredIntegrationTest extends AccountConcurrencyIntegrationTest {
}
