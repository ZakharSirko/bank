package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * DEVELOPMENT AND TESTS ONLY (profile "simulator"). Shared part of the saga participant stand-ins:
 * {@link FraudServiceSimulator} and {@link AccountServiceSimulator}. Each can be switched off on its own:
 * <pre>
 *   simulator.fraud.enabled=false     -> the fraud decision comes from the real fraud-service
 *   simulator.account.enabled=false   -> account.commands are handled by the real account-service
 * </pre>
 * The cents of the amount pick the behaviour:
 * <pre>
 *   .13 -> CreditFailed             (compensation path)                [account]
 *   .14 -> ReserveFailed            (insufficient funds)               [account]
 *   .15 -> FraudReview              (manual review)                    [fraud]
 *   .16 -> FraudRejected                                               [fraud]
 *   .17 -> every reply twice        (duplicate delivery)               [both]
 *   .18 -> silent on CreditBeneficiary (timeouts, retries, escalation) [account]
 *   other -> the happy path
 * </pre>
 */
@Component
@Profile("simulator")
public class ParticipantSimulator {

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;

    public ParticipantSimulator(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    JsonNode read(String json) throws JsonProcessingException {
        return mapper.readTree(json);
    }

    void reply(String topic, String type, String reason, JsonNode command, boolean duplicate)
            throws JsonProcessingException {
        String transferId = command.path("transferId").asText();
        ObjectNode node = mapper.createObjectNode();
        node.put("eventId", UUID.randomUUID().toString());
        node.put("eventType", type);
        node.put("transferId", transferId);
        node.put("accountId", command.path("accountId").asText());
        if (reason != null) {
            node.put("reason", reason);
        }
        String payload = mapper.writeValueAsString(node);
        kafka.send(topic, transferId, payload);
        if (duplicate) {
            kafka.send(topic, transferId, payload); // the same eventId: a genuine redelivery
        }
    }

    static int cents(JsonNode command) {
        BigDecimal value = command.path("amount").path("value").decimalValue();
        return value.remainder(BigDecimal.ONE).movePointRight(2).abs().intValue();
    }
}
