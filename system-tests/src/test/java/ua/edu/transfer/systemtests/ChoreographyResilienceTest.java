package ua.edu.transfer.systemtests;

/** Resilience scenarios for v2, choreography. */
class ChoreographyResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v2";
    }
}
