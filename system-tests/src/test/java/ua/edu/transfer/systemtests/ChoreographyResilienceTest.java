package ua.edu.transfer.systemtests;

/** Сценарії відмовостійкості для v2 - хореографія. */
class ChoreographyResilienceTest extends SagaResilienceTest {

    @Override
    String version() {
        return "v2";
    }
}
