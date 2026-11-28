package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.TopicProperties;

/** Stand-in for fraud-service (profile "simulator", off with simulator.fraud.enabled=false). */
@Component
@Profile("simulator")
@ConditionalOnProperty(name = "simulator.fraud.enabled", havingValue = "true", matchIfMissing = true)
public class FraudServiceSimulator {

    private final ParticipantSimulator simulator;
    private final TopicProperties topics;

    public FraudServiceSimulator(ParticipantSimulator simulator, TopicProperties topics) {
        this.simulator = simulator;
        this.topics = topics;
    }

    @KafkaListener(topics = "${app.kafka.topics.fraud-commands}", groupId = "transfer-simulator")
    public void onFraudCommand(String json) throws JsonProcessingException {
        JsonNode command = simulator.read(json);
        int cents = ParticipantSimulator.cents(command);
        String type = switch (cents) {
            case 15 -> "FraudReview";
            case 16 -> "FraudRejected";
            default -> "FraudApproved";
        };
        String reason = cents == 16 ? "SIMULATED_FRAUD" : null;
        simulator.reply(topics.fraudEvents(), type, reason, command, cents == 17);
    }
}
