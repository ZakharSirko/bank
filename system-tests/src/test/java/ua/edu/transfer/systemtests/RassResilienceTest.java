package ua.edu.transfer.systemtests;

/** Resilience scenarios for v3, the risk-adaptive speculative saga (RASS). */
class RassResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v3";
    }

    @Override
    String midSettlementStatus() {
        return "SETTLING";
    }
}
