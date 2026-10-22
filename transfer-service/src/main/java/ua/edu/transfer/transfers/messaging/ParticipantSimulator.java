package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.TopicProperties;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * ТІЛЬКИ ДЛЯ РОЗРОБКИ ТА ТЕСТІВ (профіль "simulator"). Замінює Fraud Service та обробку команд у Account Service,
 * яких ще немає. Поведінку керує копійчана частина суми:
 * <pre>
 *   .13 -> CreditFailed             (шлях компенсації)
 *   .14 -> ReserveFailed            (брак коштів)
 *   .15 -> FraudReview              (ручна перевірка)
 *   .16 -> FraudRejected
 *   .17 -> кожна відповідь двічі    (дублікати доставки)
 *   .18 -> мовчить на CreditBeneficiary (таймаути, повтори, ескалація)
 *   інше -> успішний сценарій
 * </pre>
 */
@Component
@Profile("simulator")
public class ParticipantSimulator {

    private static final Logger log = LoggerFactory.getLogger(ParticipantSimulator.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final TopicProperties topics;

    public ParticipantSimulator(KafkaTemplate<String, String> kafka, ObjectMapper mapper, TopicProperties topics) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topics = topics;
    }

    @KafkaListener(topics = "${app.kafka.topics.fraud-commands}", groupId = "transfer-simulator")
    public void onFraudCommand(String json) throws JsonProcessingException {
        JsonNode command = mapper.readTree(json);
        int cents = cents(command);
        String type = switch (cents) {
            case 15 -> "FraudReview";
            case 16 -> "FraudRejected";
            default -> "FraudApproved";
        };
        String reason = cents == 16 ? "SIMULATED_FRAUD" : null;
        reply(topics.fraudEvents(), type, reason, command, cents == 17);
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}", groupId = "transfer-simulator")
    public void onAccountCommand(String json) throws JsonProcessingException {
        JsonNode command = mapper.readTree(json);
        int cents = cents(command);
        String commandType = command.path("commandType").asText();

        String type = switch (commandType) {
            case "ReserveFunds" -> cents == 14 ? "ReserveFailed" : "FundsReserved";
            case "CreditBeneficiary" -> cents == 13 ? "CreditFailed" : (cents == 18 ? null : "Credited");
            case "ConfirmDebit" -> "Debited";
            case "ReleaseFunds" -> "FundsReleased";
            default -> null;
        };
        if (type == null) {
            log.info("Simulator: no reply to {} for transfer {}", commandType, command.path("transferId").asText());
            return;
        }
        String reason = switch (type) {
            case "ReserveFailed" -> "INSUFFICIENT_FUNDS";
            case "CreditFailed" -> "BENEFICIARY_REJECTED";
            default -> null;
        };
        reply(topics.accountReplies(), type, reason, command, cents == 17);
    }

    private void reply(String topic, String type, String reason, JsonNode command, boolean duplicate)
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
            kafka.send(topic, transferId, payload); // той самий eventId: справжня повторна доставка
        }
    }

    private static int cents(JsonNode command) {
        BigDecimal value = command.path("amount").path("value").decimalValue();
        return value.remainder(BigDecimal.ONE).movePointRight(2).abs().intValue();
    }
}
