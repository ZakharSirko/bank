package ua.edu.transfer.systemtests;

/** Resilience scenarios for v1, orchestration. */
class OrchestrationResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v1";
    }
}
