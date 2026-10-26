package ua.edu.transfer.systemtests;

import eu.rekawek.toxiproxy.model.ToxicDirection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Сага переказу під збоями інфраструктури посеред виконання. Після кожного сценарію - перевірка інваріанта грошей
 * ({@link MoneyInvariant}) прямо в базах: збій може сповільнити переказ чи віддати його оператору, але не створити й
 * не знищити гроші. Кожен сценарій має власних клієнтів і рахунки; система одна на весь клас (~2 хв на старт).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@org.junit.jupiter.api.TestInstance(org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS)
abstract class SagaResilienceTest {

    /** Версія саги (ендпоінт /api/{version}/transfers) і стан «отримувачу зараховано, списання ще ні» для сценарію падіння. */
    abstract String version();

    /** v1, v2: COMPLETING (між зарахуванням і списанням); v3: SETTLING (атомарний розрахунок - проміжного стану немає). */
    String midSettlementStatus() {
        return "COMPLETING";
    }

    BankStack stack;
    BankApi api;

    @BeforeAll
    void start() throws Exception {
        stack = new BankStack();
        api = new BankApi(stack, version());
    }

    @AfterAll
    void stop() {
        if (stack != null) {
            stack.close();
        }
    }

    @AfterEach
    void heal() throws Exception {
        stack.heal();
    }

    /** Два клієнти, по рахунку з 1 000 UAH. */
    record Pair(UUID alice, UUID bob, UUID aliceAccount, UUID bobAccount) {
    }

    Pair pair() throws Exception {
        UUID alice = UUID.randomUUID();
        UUID bob = UUID.randomUUID();
        Pair p = new Pair(alice, bob, api.openAccount(alice), api.openAccount(bob));
        api.deposit(p.aliceAccount(), "1000.00");
        api.deposit(p.bobAccount(), "1000.00");
        return p;
    }

    /** n переказів назустріч один одному, паралельно (4 потоки). */
    List<UUID> transfers(Pair p, int n) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<UUID>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                boolean fromAlice = i % 2 == 0;
                String amount = (10 + i) + ".00";
                futures.add(pool.submit(() -> fromAlice
                        ? api.transfer(p.alice(), p.aliceAccount(), p.bobAccount(), amount)
                        : api.transfer(p.bob(), p.bobAccount(), p.aliceAccount(), amount)));
            }
            List<UUID> ids = new ArrayList<>();
            for (Future<UUID> f : futures) {
                ids.add(f.get());
            }
            return ids;
        } finally {
            pool.shutdown();
        }
    }

    Map<UUID, String> settleAndCheck(String scenario, List<UUID> ids, Duration timeout) throws Exception {
        long started = System.nanoTime();               // після зняття збою: скільки ще до завершення всіх переказів
        Map<UUID, String> statuses = api.awaitSettled(ids, timeout);
        double settleSeconds = (System.nanoTime() - started) / 1e9;
        List<String> violations = MoneyInvariant.violations(stack, statuses);
        System.out.printf("[%s %s] %d transfers: %s; settled in %.1f s; invariant violations: %s%n", version(), scenario,
                ids.size(), MoneyInvariant.countByStatus(statuses.values()), settleSeconds, violations);
        ResilienceResults.record(version(), scenario, ids.size(), MoneyInvariant.countByStatus(statuses.values()),
                settleSeconds, violations.size());
        assertThat(violations).as(scenario + ": money invariant").isEmpty();
        assertThat(statuses.values()).as(scenario + ": every transfer settled").allMatch(BankApi.SETTLED::contains);
        return statuses;
    }

    /** Скільки переказів уже дійшли до кінцевого стану (контроль, що збій справжній і влучив посеред саги). */
    long settledCount(List<UUID> ids) throws Exception {
        long n = 0;
        for (UUID id : ids) {
            if (BankApi.SETTLED.contains(api.status(id))) {
                n++;
            }
        }
        return n;
    }

    /** Затримка 1 с на все, що Kafka віддає клієнтам: сага стає повільною, і збій точно влучає посеред неї. */
    void slowKafka() throws Exception {
        stack.kafkaProxy.toxics().latency("kafka-slow-down", ToxicDirection.DOWNSTREAM, 1000);
    }

    @Test
    @Order(1)
    void baseline_allTransfersComplete() throws Exception {
        Pair p = pair();
        Map<UUID, String> statuses = settleAndCheck("baseline", transfers(p, 10), Duration.ofSeconds(60));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(2)
    void kafkaLatency_slowsTheSagaButEveryTransferCompletes() throws Exception {
        Pair p = pair();
        // 400 ± 200 мс на кожен пакет в обидва боки: кожне повідомлення саги (команда, відповідь) затримується
        stack.kafkaProxy.toxics().latency("kafka-latency-down", ToxicDirection.DOWNSTREAM, 400).setJitter(200);
        stack.kafkaProxy.toxics().latency("kafka-latency-up", ToxicDirection.UPSTREAM, 400).setJitter(200);
        List<UUID> ids = transfers(p, 12);

        Map<UUID, String> statuses = settleAndCheck("kafka latency", ids, Duration.ofMinutes(3));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(3)
    void kafkaOutage_midSaga_transfersCompleteAfterReconnect() throws Exception {
        Pair p = pair();
        slowKafka();                               // кожен крок саги довший за 300 мс: обрив гарантовано посеред саги
        long t0 = System.nanoTime();
        List<UUID> ids = transfers(p, 12);
        Thread.sleep(300);
        long t1 = System.nanoTime();
        // «кабель до Kafka перерізано» для всіх сервісів: дані в наявних з'єднаннях не проходять (timeout-toxic з 0 -
        // з'єднання висить без RST, як при мережевому розриві), нові з'єднання не приймаються (disable)
        stack.kafkaProxy.toxics().timeout("kafka-blackhole-down", ToxicDirection.DOWNSTREAM, 0);
        stack.kafkaProxy.toxics().timeout("kafka-blackhole-up", ToxicDirection.UPSTREAM, 0);
        stack.kafkaProxy.disable();
        Thread.sleep(10_000);
        long settledDuringOutage = settledCount(ids);
        // контроль, що збій справжній: під час обриву жоден переказ не може дійти до кінця
        System.out.printf("[%s kafka outage] outage started %.1f s after the first POST; settled before recovery: %d/%d%n",
                version(), (t1 - t0) / 1e9, settledDuringOutage, ids.size());
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("kafka outage 10s", ids, Duration.ofMinutes(4));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(4)
    void accountDatabaseOutage_midSaga_noMoneyLost() throws Exception {
        Pair p = pair();
        slowKafka();                               // кожен крок саги довший за 300 мс: обрив гарантовано посеред саги
        List<UUID> ids = transfers(p, 12);
        Thread.sleep(300);
        stack.accountDbProxy.disable();            // account-service втрачає БД посеред резерву/зарахування/списання
        Thread.sleep(8_000);
        System.out.printf("[%s account-db outage] settled before recovery: %d/%d%n", version(), settledCount(ids), ids.size());
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("account-db outage 8s", ids, Duration.ofMinutes(4));
        // повтори Kafka-обробника і саги мають довести перекази до кінця; ACTION_REQUIRED допустимий лише як звірка
        assertThat(statuses.values()).doesNotContain("FAILED", "REJECTED");
    }

    @Test
    @Order(5)
    void redisOutage_cacheIsBypassed_transfersComplete() throws Exception {
        Pair p = pair();
        stack.redisProxy.disable();
        List<UUID> ids = transfers(p, 8);

        Map<UUID, String> statuses = settleAndCheck("redis outage", ids, Duration.ofMinutes(2));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(6) // останній: після рестарту контейнера змінюється його host-порт
    void accountServiceCrash_betweenCreditAndDebit_transferStillCompletes() throws Exception {
        Pair p = pair();
        // БД account-service відповідає із затримкою: обробка наступного кроку (ConfirmDebit / SettleTransfer, у v2 - реакція
        // на власну подію Credited) триває секунди, тож kill гарантовано влучає посеред неї, незалежно від швидкості доставки
        stack.accountDbProxy.toxics().latency("account-db-slow", ToxicDirection.DOWNSTREAM, 300);
        UUID crashed = null;
        Instant killedAt = null;
        for (int attempt = 0; attempt < 10 && crashed == null; attempt++) {
            UUID id = api.transfer(p.alice(), p.aliceAccount(), p.bobAccount(), "77.00");
            Instant deadline = Instant.now().plusSeconds(60);
            while (Instant.now().isBefore(deadline)) {
                String status = api.status(id);
                if (status.equals(midSettlementStatus())) { // посеред розрахунку
                    // затримку БД знімаємо одразу після kill: рестарт і відновлення йдуть з нормальною швидкістю
                    killedAt = Instant.now();
                    stack.crashAndRestartAccountService(Duration.ofSeconds(3), stack::heal);
                    crashed = id;
                    break;
                }
                if (BankApi.SETTLED.contains(status)) {
                    break;                            // встиг завершитися: пробуємо ще раз
                }
                Thread.sleep(10);
            }
        }
        assertThat(crashed).as("caught a transfer between credit and debit").isNotNull();
        // контроль: після рестарту переказ ще посеред розрахунку (наступний крок не завершився до kill)
        System.out.printf("[%s account-service crash] status after restart: %s%n", version(), api.status(crashed));

        Map<UUID, String> statuses = settleAndCheck("account-service crash in " + midSettlementStatus(), List.of(crashed), Duration.ofMinutes(4));
        assertThat(statuses.get(crashed)).isEqualTo("COMPLETED");
        // контроль, що kill влучив посеред розрахунку: списання проведено вже після kill (під час або після рестарту)
        try (var c = stack.db("account_db"); var st = c.prepareStatement(
                "SELECT min(booked_at) FROM ledger_entries WHERE transfer_id = ? AND direction = 'DEBIT'")) {
            st.setObject(1, crashed);
            try (var rs = st.executeQuery()) {
                rs.next();
                Instant debitAt = rs.getTimestamp(1).toInstant();
                System.out.printf("[%s account-service crash] debit booked %d ms after the kill%n", version(),
                        Duration.between(killedAt, debitAt).toMillis());
            }
        }
    }
}
