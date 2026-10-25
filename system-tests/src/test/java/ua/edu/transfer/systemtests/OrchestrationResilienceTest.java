package ua.edu.transfer.systemtests;

/** Сценарії відмовостійкості для v1 - оркестрація. */
class OrchestrationResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v1";
    }
}
