package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.Test;
import ua.edu.transfer.account.saga.ChoreographyEvent;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The choreography events of the contract (contracts/kafka/choreography-event.schema.json, its examples) that
 * account-service acts on, and the step each one starts - including ReleaseRequested, the operator rollback of v2.
 */
class ChoreographyStepsContractTest {

    private static final ObjectMapper MAPPER = JsonMapper.builder().findAndAddModules().build();

    @Test
    void contractExamples_startTheirAccountSteps() throws Exception {
        File schema = new File("../contracts/kafka/choreography-event.schema.json");
        Map<String, Optional<String>> steps = new HashMap<>();
        for (JsonNode example : MAPPER.readTree(schema).get("examples")) {
            ChoreographyEvent event = MAPPER.treeToValue(example, ChoreographyEvent.class);
            steps.put(event.eventType(), ChoreographyListener.commandType(event));
        }
        assertThat(steps.get("ReleaseRequested")).contains("ReleaseFunds");
        assertThat(steps.get("FundsReserved")).contains("CreditBeneficiary");
        assertThat(steps.get("TransferRequested")).as("fraud-service's step, not ours").isEmpty();
    }
}
