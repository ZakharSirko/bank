package ua.edu.transfer.systemtests;

import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Resilience scenarios for v2, choreography. */
class ChoreographyResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v2";
    }

    /**
     * v2 has no coordinator to repeat steps: an event dead-lettered during an account-db outage used to stall its
     * transfer for good. A 15 s outage is now waited for (database unavailable: retried without limit).
     */
    @Test
    @Order(8)
    void accountDatabaseOutage_15s_noStalledTransfer() throws Exception {
        Pair pair = pair();
        slowKafka();
        List<UUID> ids = transfers(pair, 12);
        Thread.sleep(300);
        stack.accountDbProxy.disable();
        Thread.sleep(15_000);
        stack.heal();

        Map<UUID, String> statuses = settleAndCheck("account-db outage 15s (v2)", ids, Duration.ofMinutes(4));
        assertThat(statuses.values()).doesNotContain("ACTION_REQUIRED", "FAILED", "REJECTED");
    }
}
