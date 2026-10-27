package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.BatchRowLocks;
import ua.edu.transfer.account.saga.ChoreographyEvent;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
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
 * Пачка подій - одна транзакція ({@link BatchProcessing}) з наперед заблокованими рахунками й резервами.
 */
@Component
public class ChoreographyListener {

    private static final Logger log = LoggerFactory.getLogger(ChoreographyListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final BatchProcessing batch;
    private final BatchRowLocks locks;

    public ChoreographyListener(AccountCommandHandler handler, ObjectMapper mapper, BatchProcessing batch,
                                BatchRowLocks locks) {
        this.handler = handler;
        this.mapper = mapper;
        this.batch = batch;
        this.locks = locks;
    }

    @KafkaListener(topics = "${app.kafka.topics.choreography}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onEvents(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::accountsOf, this::lockRows, this::onEvent);
    }

    /** Рахунки, які заблокує крок події (бюджет під-пачок); подія не наша чи не розбирається - порожньо. */
    Collection<UUID> accountsOf(ConsumerRecord<String, String> record) {
        try {
            ChoreographyEvent e = mapper.readValue(record.value(), ChoreographyEvent.class);
            return complete(e) ? command(e).<Collection<UUID>>map(locks::accountsOf).orElse(List.of()) : List.of();
        } catch (JsonProcessingException | RuntimeException e) {
            return List.of();
        }
    }

    /** Рядки кроків пачки - наперед; подія, що не розбирається чи неповна, тут пропускається (її відхилить onEvent). */
    void lockRows(List<ConsumerRecord<String, String>> records) {
        List<AccountCommand> commands = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                ChoreographyEvent e = mapper.readValue(record.value(), ChoreographyEvent.class);
                if (complete(e)) {
                    command(e).ifPresent(commands::add);
                }
            } catch (JsonProcessingException | RuntimeException e) {
                // отруйний запис: пачка відкотиться на ньому і піде поодинці
            }
        }
        locks.lockFor(commands);
    }

    void onEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent e = mapper.readValue(record.value(), ChoreographyEvent.class);
        if (commandType(e).isEmpty()) {
            return; // не наш крок
        }
        if (!complete(e)) {
            throw new IllegalArgumentException("Incomplete choreography event " + e.eventType()); // -> DLT
        }
        AccountCommand command = command(e).orElseThrow();
        var result = handler.handle(command, AccountCommandHandler.Channel.CHOREOGRAPHY);
        log.debug("Choreography {} -> {} for transfer {}: {}", e.eventType(), command.commandType(), e.transferId(), result);
    }

    private static Optional<String> commandType(ChoreographyEvent e) {
        return Optional.ofNullable(switch (String.valueOf(e.eventType())) {
            case "FraudApproved", "ReviewApproved" -> "ReserveFunds";
            case "FundsReserved" -> "CreditBeneficiary";
            case "Credited" -> "ConfirmDebit";
            case "CreditFailed" -> "ReleaseFunds";
            default -> null;
        });
    }

    private static boolean complete(ChoreographyEvent e) {
        return e.eventId() != null && e.transferId() != null && e.amount() != null && e.sourceAccountId() != null;
    }

    private static Optional<AccountCommand> command(ChoreographyEvent e) {
        return commandType(e).map(commandType -> {
            UUID accountId = commandType.equals("CreditBeneficiary") ? e.destinationAccountId() : e.sourceAccountId();
            return new AccountCommand(
                    UUID.nameUUIDFromBytes((e.eventId() + ":" + commandType).getBytes(StandardCharsets.UTF_8)),
                    commandType, e.transferId(), accountId, e.sourceAccountId(), e.destinationAccountId(),
                    new AccountCommand.Amount(e.amount().value(), e.amount().currency()), 0, e.occurredAt(), e.initiatorId());
        });
    }
}
