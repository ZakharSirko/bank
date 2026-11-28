package ua.edu.transfer.history;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionCategory;
import ua.edu.transfer.history.dto.IngestTransactionRequest;
import ua.edu.transfer.history.dto.MoneyDto;
import ua.edu.transfer.history.dto.StatementSummary;
import ua.edu.transfer.history.dto.TransactionMapper;
import ua.edu.transfer.history.repository.TransactionRepository;
import ua.edu.transfer.history.service.StatisticsService;
import ua.edu.transfer.history.service.TransactionService;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Aggregation cache: a repeated request is served by Redis (proof: a document inserted behind the service's back is not
 * visible), and a new account event through TransactionService invalidates exactly that account's statistics.
 */
@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false"})
@Testcontainers
class StatisticsCacheIntegrationTest {

    @Container
    @ServiceConnection
    static MongoDBContainer mongodb = new MongoDBContainer("mongo:7.0");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    private static final Instant FROM = Instant.parse("2026-10-01T00:00:00Z");
    private static final Instant TO = Instant.parse("2026-11-01T00:00:00Z");

    @Autowired StatisticsService statistics;
    @Autowired TransactionService transactions;
    @Autowired TransactionRepository repository;
    @Autowired StringRedisTemplate redisTemplate;

    @BeforeEach
    void clean() {
        repository.deleteAll();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushAll();
    }

    private static IngestTransactionRequest event(UUID account, String amount) {
        return new IngestTransactionRequest(UUID.randomUUID(), UUID.randomUUID(), account, Direction.DEBIT,
                new MoneyDto(new BigDecimal(amount), "UAH"), null, null, TransactionCategory.TRANSFER, List.of(),
                Instant.parse("2026-10-10T10:00:00Z"), UUID.randomUUID());
    }

    @Test
    void repeatedQuery_isServedFromRedis() {
        UUID account = UUID.randomUUID();
        transactions.ingest(event(account, "100.00"));

        StatementSummary first = statistics.summary(account, "UAH", FROM, TO);
        // write behind TransactionService's back: the database changed, the account version did not
        repository.insert(TransactionMapper.toRecord(event(account, "999.00")));
        StatementSummary second = statistics.summary(account, "UAH", FROM, TO);

        assertEquals(1, first.count());
        assertEquals(first, second, "the second call must come from the cache, not from MongoDB");
        assertFalse(redisTemplate.keys("transaction-service:v1:stats-summary::" + account + "*").isEmpty());
    }

    @Test
    void newEventForAccount_invalidatesItsStatistics_only() {
        UUID account = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        transactions.ingest(event(account, "100.00"));
        transactions.ingest(event(other, "1.00"));
        statistics.summary(account, "UAH", FROM, TO);
        statistics.dailyTurnover(account, "UAH", FROM, TO);
        StatementSummary otherBefore = statistics.summary(other, "UAH", FROM, TO);

        transactions.ingest(event(account, "50.00"));                       // account version +1
        repository.insert(TransactionMapper.toRecord(event(other, "7.00"))); // behind the service's back

        StatementSummary after = statistics.summary(account, "UAH", FROM, TO);
        assertEquals(2, after.count());
        assertEquals(0, new BigDecimal("150").compareTo(after.totalDebit()));
        assertEquals(0, new BigDecimal("150").compareTo(
                statistics.dailyTurnover(account, "UAH", FROM, TO).get(0).debit()));
        assertEquals(otherBefore, statistics.summary(other, "UAH", FROM, TO), "other accounts keep their cache");
    }

    @Test
    void differentParameters_areCachedSeparately() {
        UUID account = UUID.randomUUID();
        transactions.ingest(event(account, "100.00"));

        assertEquals(1, statistics.summary(account, "UAH", FROM, TO).count());
        assertEquals(0, statistics.summary(account, "USD", FROM, TO).count());
        assertEquals(0, statistics.summary(account, "UAH", TO, TO.plusSeconds(86_400)).count());
    }
}
