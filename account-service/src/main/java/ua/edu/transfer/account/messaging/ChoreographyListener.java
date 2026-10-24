package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.ChoreographyEvent;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * v2 (хореографія): account-service сам вирішує, який крок робити, за подією попереднього кроку.
 * <pre>
 *   FraudApproved / ReviewApproved -> резерв коштів відправника
 *   FundsReserved                  -> зарахування отримувачу
 *   Credited                       -> списання з резерву відправника
 *   CreditFailed                   -> компенсація: зняття резерву
 * </pre>
 * Крок виконує той самий {@link AccountCommandHandler} (ті самі запобіжники), а результат публікується подією.
 * commandId детермінований за id події, тож повторна доставка обробляється один раз.
 */
@Component
public class ChoreographyListener {

    private static final Logger log = LoggerFactory.getLogger(ChoreographyListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;

    public ChoreographyListener(AccountCommandHandler handler, ObjectMapper mapper) {
        this.handler = handler;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${app.kafka.topics.choreography}",
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent e = mapper.readValue(record.value(), ChoreographyEvent.class);
        String commandType = switch (String.valueOf(e.eventType())) {
            case "FraudApproved", "ReviewApproved" -> "ReserveFunds";
            case "FundsReserved" -> "CreditBeneficiary";
            case "Credited" -> "ConfirmDebit";
            case "CreditFailed" -> "ReleaseFunds";
            default -> null;
        };
        if (commandType == null) {
            return; // не наш крок
        }
        if (e.eventId() == null || e.transferId() == null || e.amount() == null || e.sourceAccountId() == null) {
            throw new IllegalArgumentException("Incomplete choreography event " + e.eventType()); // -> DLT
        }
        UUID accountId = commandType.equals("CreditBeneficiary") ? e.destinationAccountId() : e.sourceAccountId();
        AccountCommand command = new AccountCommand(
                UUID.nameUUIDFromBytes((e.eventId() + ":" + commandType).getBytes(StandardCharsets.UTF_8)),
                commandType, e.transferId(), accountId, e.sourceAccountId(), e.destinationAccountId(),
                new AccountCommand.Amount(e.amount().value(), e.amount().currency()), 0, e.occurredAt(), e.initiatorId());
        var result = handler.handle(command, AccountCommandHandler.Channel.CHOREOGRAPHY);
        log.debug("Choreography {} -> {} for transfer {}: {}", e.eventType(), commandType, e.transferId(), result);
    }
}
