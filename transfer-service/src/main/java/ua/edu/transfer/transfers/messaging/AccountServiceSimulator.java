package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.TopicProperties;

/**
 * Stand-in for account-service command handling (profile "simulator", off with simulator.account.enabled=false).
 * The real implementation is AccountCommandHandler in account-service. Never enable both: they consume account.commands
 * in different consumer groups, so every command would get two replies.
 */
@Component
@Profile("simulator")
@ConditionalOnProperty(name = "simulator.account.enabled", havingValue = "true", matchIfMissing = true)
public class AccountServiceSimulator {

    private static final Logger log = LoggerFactory.getLogger(AccountServiceSimulator.class);

    private final ParticipantSimulator simulator;
    private final TopicProperties topics;

    public AccountServiceSimulator(ParticipantSimulator simulator, TopicProperties topics) {
        this.simulator = simulator;
        this.topics = topics;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}", groupId = "transfer-simulator")
    public void onAccountCommand(String json) throws JsonProcessingException {
        JsonNode command = simulator.read(json);
        int cents = ParticipantSimulator.cents(command);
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
        simulator.reply(topics.accountReplies(), type, reason, command, cents == 17);
    }
}
