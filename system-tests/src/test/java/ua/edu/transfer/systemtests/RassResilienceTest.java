package ua.edu.transfer.systemtests;

/** Сценарії відмовостійкості для v3 - ризик-адаптивна спекулятивна сага (RASS). */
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
