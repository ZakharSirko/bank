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
 * The transfer saga under infrastructure failures in mid-flight. After every scenario the money invariant
 * ({@link MoneyInvariant}) is checked directly in the databases: a failure may slow a transfer down or hand it to an
 * operator, but never create or destroy money. Each scenario has its own clients and accounts; one system per class
 * (~2 min to start).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@org.junit.jupiter.api.TestInstance(org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS)
abstract class SagaResilienceTest {

    /**
     * Saga version (endpoint /api/{version}/transfers) and the "beneficiary credited, not yet debited" state for the crash scenario.
     */
    abstract String version();

    /** v1, v2: COMPLETING (between credit and debit); v3: SETTLING (atomic settlement, no intermediate state). */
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

    /** Two clients with one 1 000 UAH account each. */
    record Pair(UUID alice, UUID bob, UUID aliceAccount, UUID bobAccount) {
    }

    Pair pair() throws Exception {
        UUID alice = UUID.randomUUID();
        UUID bob = UUID.randomUUID();
        Pair pair = new Pair(alice, bob, api.openAccount(alice), api.openAccount(bob));
        api.deposit(pair.aliceAccount(), "1000.00");
        api.deposit(pair.bobAccount(), "1000.00");
        return pair;
    }

    /** {@code count} transfers back and forth between them, in parallel (4 threads). */
    List<UUID> transfers(Pair pair, int count) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<UUID>> futures = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                boolean fromAlice = index % 2 == 0;
                String amount = (10 + index) + ".00";
                futures.add(pool.submit(() -> fromAlice
                        ? api.transfer(pair.alice(), pair.aliceAccount(), pair.bobAccount(), amount)
                        : api.transfer(pair.bob(), pair.bobAccount(), pair.aliceAccount(), amount)));
            }
            List<UUID> ids = new ArrayList<>();
            for (Future<UUID> future : futures) {
                ids.add(future.get());
            }
            return ids;
        } finally {
            pool.shutdown();
        }
    }

    Map<UUID, String> settleAndCheck(String scenario, List<UUID> ids, Duration timeout) throws Exception {
        long started = System.nanoTime();               // after the failure is removed: how long until all transfers finish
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

    /** How many transfers already reached a terminal state (proves the failure was real and hit mid-saga). */
    long settledCount(List<UUID> ids) throws Exception {
        long settled = 0;
        for (UUID id : ids) {
            if (BankApi.SETTLED.contains(api.status(id))) {
                settled++;
            }
        }
        return settled;
    }

    /** A 1 s delay on everything Kafka sends to clients: the saga becomes slow and a failure surely hits mid-saga. */
    void slowKafka() throws Exception {
        stack.kafkaProxy.toxics().latency("kafka-slow-down", ToxicDirection.DOWNSTREAM, 1000);
    }

    @Test
    @Order(1)
    void baseline_allTransfersComplete() throws Exception {
        Pair pair = pair();
        Map<UUID, String> statuses = settleAndCheck("baseline", transfers(pair, 10), Duration.ofSeconds(60));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(2)
    void kafkaLatency_slowsTheSagaButEveryTransferCompletes() throws Exception {
        Pair pair = pair();
        // 400 +- 200 ms per packet in both directions: every saga message (command, reply) is delayed
        stack.kafkaProxy.toxics().latency("kafka-latency-down", ToxicDirection.DOWNSTREAM, 400).setJitter(200);
        stack.kafkaProxy.toxics().latency("kafka-latency-up", ToxicDirection.UPSTREAM, 400).setJitter(200);
        List<UUID> ids = transfers(pair, 12);

        Map<UUID, String> statuses = settleAndCheck("kafka latency", ids, Duration.ofMinutes(3));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(3)
    void kafkaOutage_midSaga_transfersCompleteAfterReconnect() throws Exception {
        Pair pair = pair();
        slowKafka();                               // every saga step takes longer than 300 ms: the cut surely hits mid-saga
        long t0 = System.nanoTime();
        List<UUID> ids = transfers(pair, 12);
        Thread.sleep(300);
        long t1 = System.nanoTime();
        // "cable to Kafka cut" for all services: data on existing connections stops (a timeout toxic of 0, the connection
        // hangs without RST like a network partition) and new connections are refused (disable)
        stack.kafkaProxy.toxics().timeout("kafka-blackhole-down", ToxicDirection.DOWNSTREAM, 0);
        stack.kafkaProxy.toxics().timeout("kafka-blackhole-up", ToxicDirection.UPSTREAM, 0);
        stack.kafkaProxy.disable();
        Thread.sleep(10_000);
        long settledDuringOutage = settledCount(ids);
        // proof that the failure is real: no transfer can finish during the cut
        System.out.printf("[%s kafka outage] outage started %.1f s after the first POST; settled before recovery: %d/%d%n",
                version(), (t1 - t0) / 1e9, settledDuringOutage, ids.size());
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("kafka outage 10s", ids, Duration.ofMinutes(4));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    @Test
    @Order(4)
    void accountDatabaseOutage_midSaga_noMoneyLost() throws Exception {
        Pair pair = pair();
        slowKafka();                               // every saga step takes longer than 300 ms: the cut surely hits mid-saga
        List<UUID> ids = transfers(pair, 12);
        Thread.sleep(300);
        stack.accountDbProxy.disable();            // account-service loses its database in the middle of reserve/credit/debit
        Thread.sleep(8_000);
        System.out.printf("[%s account-db outage] settled before recovery: %d/%d%n", version(), settledCount(ids), ids.size());
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("account-db outage 8s", ids, Duration.ofMinutes(4));
        // the Kafka handler's and the saga's retries must finish the transfers; ACTION_REQUIRED is allowed only as reconciliation
        assertThat(statuses.values()).doesNotContain("FAILED", "REJECTED");
    }

    @Test
    @Order(5)
    void redisOutage_cacheIsBypassed_transfersComplete() throws Exception {
        Pair pair = pair();
        stack.redisProxy.disable();
        List<UUID> ids = transfers(pair, 8);

        Map<UUID, String> statuses = settleAndCheck("redis outage", ids, Duration.ofMinutes(2));
        assertThat(statuses.values()).containsOnly("COMPLETED");
    }

    /**
     * transfer-db unreachable for 40 s while replies arrive (2 s pool timeout): replies wait (retried while the database
     * is down, not dead-lettered) and are applied once it is back; no transfer needs an operator, nothing goes to a DLT.
     * Guards the common error handler (2afd906) and the repeated replies (89f65f3, fraud-service): on the code before
     * them (7cf7d06) v1 lost fraud replies and 2 of 12 transfers ended in MANUAL_REVIEW. For v2 and v3 a general check.
     */
    @Test
    @Order(6)
    void transferDatabaseOutage_40s_repliesWait_noTransferNeedsAnOperator() throws Exception {
        Pair pair = pair();
        long deadLettersBefore = stack.deadLetters();
        slowKafka();
        List<UUID> ids = transfers(pair, 12);
        Thread.sleep(300);
        stack.transferDbProxy.disable();
        Thread.sleep(40_000);
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("transfer-db outage 40s", ids, Duration.ofMinutes(4));
        assertThat(statuses.values()).as("all completed").containsOnly("COMPLETED").hasSize(12);
        assertThat(stack.deadLetters()).as("nothing dead-lettered").isEqualTo(deadLettersBefore);
    }

    /**
     * The Kafka broker restarts mid-saga: every transfer still settles, no money lost, no operator work. A general
     * resilience check: it passes on the code before the Stage 2 changes too (audit), so it does not guard them.
     */
    @Test
    @Order(7)
    void kafkaBrokerRestart_midSaga_transfersSettle() throws Exception {
        Pair pair = pair();
        slowKafka();
        List<UUID> ids = transfers(pair, 12);
        Thread.sleep(300);
        stack.heal();                              // the latency toxic goes; the restart is the failure
        stack.restartKafka();

        Map<UUID, String> statuses = settleAndCheck("kafka broker restart", ids, Duration.ofMinutes(4));
        assertThat(statuses.values()).doesNotContain("ACTION_REQUIRED", "FAILED", "REJECTED");
    }

    @Test
    @Order(9) // last: after a container restart its host port changes
    void accountServiceCrash_betweenCreditAndDebit_transferStillCompletes() throws Exception {
        Pair pair = pair();
        // the account-service database answers slowly: handling the next step (ConfirmDebit / SettleTransfer; in v2 the
        // reaction to its own Credited event) takes seconds, so the kill surely hits mid-step, whatever the delivery speed
        stack.accountDbProxy.toxics().latency("account-db-slow", ToxicDirection.DOWNSTREAM, 300);
        UUID crashed = null;
        Instant killedAt = null;
        for (int attempt = 0; attempt < 10 && crashed == null; attempt++) {
            UUID id = api.transfer(pair.alice(), pair.aliceAccount(), pair.bobAccount(), "77.00");
            Instant deadline = Instant.now().plusSeconds(60);
            while (Instant.now().isBefore(deadline)) {
                String status = api.status(id);
                if (status.equals(midSettlementStatus())) { // mid-settlement
                    // the database delay is removed right after the kill: restart and recovery run at normal speed
                    killedAt = Instant.now();
                    stack.crashAndRestartAccountService(Duration.ofSeconds(3), stack::heal);
                    crashed = id;
                    break;
                }
                if (BankApi.SETTLED.contains(status)) {
                    break;                            // it managed to finish: try again
                }
                Thread.sleep(10);
            }
        }
        assertThat(crashed).as("caught a transfer between credit and debit").isNotNull();
        // proof: after the restart the transfer is still mid-settlement (the next step had not finished before the kill)
        System.out.printf("[%s account-service crash] status after restart: %s%n", version(), api.status(crashed));

        Map<UUID, String> statuses = settleAndCheck("account-service crash in " + midSettlementStatus(), List.of(crashed), Duration.ofMinutes(4));
        assertThat(statuses.get(crashed)).isEqualTo("COMPLETED");
        // proof that the kill hit mid-settlement: the debit was booked after the kill (during or after the restart)
        try (var connection = stack.db("account_db"); var st = connection.prepareStatement(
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
