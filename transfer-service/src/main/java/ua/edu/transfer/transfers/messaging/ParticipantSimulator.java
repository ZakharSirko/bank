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
 * ТІЛЬКИ ДЛЯ РОЗРОБКИ ТА ТЕСТІВ (профіль "simulator"). Спільна частина заглушок учасників саги:
 * {@link FraudServiceSimulator} (Fraud Service, якого ще немає) та {@link AccountServiceSimulator}
 * (обробка команд Account Service). Кожну заглушку можна вимкнути окремо:
 * <pre>
 *   simulator.fraud.enabled=false     -> рішення антифроду чекаємо від реального Fraud Service
 *   simulator.account.enabled=false   -> команди account.commands обробляє реальний account-service
 * </pre>
 * Поведінку заглушок керує копійчана частина суми:
 * <pre>
 *   .13 -> CreditFailed             (шлях компенсації)                [account]
 *   .14 -> ReserveFailed            (брак коштів)                      [account]
 *   .15 -> FraudReview              (ручна перевірка)                  [fraud]
 *   .16 -> FraudRejected                                                [fraud]
 *   .17 -> кожна відповідь двічі    (дублікати доставки)               [обидві]
 *   .18 -> мовчить на CreditBeneficiary (таймаути, повтори, ескалація) [account]
 *   інше -> успішний сценарій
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
            kafka.send(topic, transferId, payload); // той самий eventId: справжня повторна доставка
        }
    }

    static int cents(JsonNode command) {
        BigDecimal value = command.path("amount").path("value").decimalValue();
        return value.remainder(BigDecimal.ONE).movePointRight(2).abs().intValue();
    }
}
