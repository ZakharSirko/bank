package ua.edu.transfer.account;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.CreateAccountRequest;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.CommandResult;
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.DepositService;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.account.TestJwt.CLIENT1;
import static ua.edu.transfer.account.TestJwt.OPERATOR;

/**
 * app.persistence.deferred-inserts=true in account-service: the outbox rows of a transaction go in at its commit.
 * Steps of one transfer in one transaction still read what they need (the ledger is written as before), the messages
 * keep their write order, and a duplicate command in the same transaction finds its reply still queued (no second
 * reply). The old path is what every other test of this module runs.
 */
@SpringBootTest(properties = {"app.persistence.deferred-inserts=true", "outbox.publisher.enabled=false",
        "spring.kafka.admin.auto-create=false", "app.kafka.saga-listener.enabled=false", "app.credits.mode=DIRECT"})
@Testcontainers
class DeferredOutboxIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired AccountCommandHandler handler;
    @Autowired AccountOpening opening;
    @Autowired DepositService deposits;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired JdbcTemplate jdbc;

    @Test
    void aWholeTransferInOneTransaction_readsItsOwnSteps_andItsMessagesKeepTheirOrder() {
        Account source = account("1000.00");
        Account destination = account("0");
        UUID transfer = UUID.randomUUID();
        List<CommandResult> results = new ArrayList<>();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            results.add(handler.handle(command(transfer, "ReserveFunds", source.getId(), source, destination)));
            results.add(handler.handle(command(transfer, "CreditBeneficiary", destination.getId(), source, destination)));
            // reads the credit booked a moment ago in this transaction (the ledger is not deferred)
            results.add(handler.handle(command(transfer, "ConfirmDebit", source.getId(), source, destination)));
        });

        assertThat(results).extracting(CommandResult::reply).containsExactly("FundsReserved", "Credited", "Debited");
        assertThat(jdbc.queryForList("SELECT event_type FROM outbox_events WHERE topic = 'account.replies' "
                + "AND aggregate_id = ? ORDER BY id", String.class, transfer.toString()))
                .containsExactly("FundsReserved", "Credited", "Debited");
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, destination.getId()))
                .isEqualByComparingTo("100.00");
        assertThat(jdbc.queryForObject("SELECT balance FROM accounts WHERE id = ?", BigDecimal.class, source.getId()))
                .isEqualByComparingTo("900.00");
    }

    @Test
    void aDuplicateInTheSameTransaction_findsItsReplyQueued_andSendsNoSecondOne() {
        Account source = account("1000.00");
        Account destination = account("0");
        UUID transfer = UUID.randomUUID();
        AccountCommand reserve = command(transfer, "ReserveFunds", source.getId(), source, destination);
        List<CommandResult> results = new ArrayList<>();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            results.add(handler.handle(reserve));
            results.add(handler.handle(reserve));
        });

        assertThat(results).extracting(CommandResult::status)
                .containsExactly(CommandResult.Status.REPLIED, CommandResult.Status.DUPLICATE);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE topic = 'account.replies' "
                + "AND aggregate_id = ?", Integer.class, transfer.toString())).isOne();
        assertThat(jdbc.queryForObject("SELECT reserved FROM accounts WHERE id = ?", BigDecimal.class, source.getId()))
                .isEqualByComparingTo("100.00");
    }

    private Account account(String deposit) {
        Account account = opening.open(new CreateAccountRequest(CLIENT1, CurrencyCode.UAH, "acc", null));
        if (new BigDecimal(deposit).signum() > 0) {
            deposits.deposit(account.getId(), OPERATOR, "seed-" + account.getId(),
                    new DepositRequest(new BigDecimal(deposit), CurrencyCode.UAH, null));
        }
        return account;
    }

    private static AccountCommand command(UUID transfer, String type, UUID accountId, Account source, Account destination) {
        UUID commandId = UUID.nameUUIDFromBytes((transfer + ":" + type).getBytes(StandardCharsets.UTF_8));
        return new AccountCommand(commandId, type, transfer, accountId, source.getId(), destination.getId(),
                new AccountCommand.Amount(new BigDecimal("100.00"), CurrencyCode.UAH), 0, Instant.now(), CLIENT1);
    }
}
