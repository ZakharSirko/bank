package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.BatchRowLocks;
import ua.edu.transfer.account.saga.CommandResult;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Споживач команд саги. At-least-once: офсети пачки комітяться після повернення методу;
 * повторна доставка безпечна завдяки processed_messages (дедуплікація за commandId).
 * Пачка (до max-poll-records) - одна транзакція ({@link BatchProcessing}) з наперед заблокованими рахунками й резервами.
 */
@Component
public class AccountCommandListener {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;
    private final BatchRowLocks locks;

    public AccountCommandListener(AccountCommandHandler handler, ObjectMapper mapper, Validator validator,
                                  BatchProcessing batch, BatchRowLocks locks) {
        this.handler = handler;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
        this.locks = locks;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onCommands(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::accountsOf, this::lockRows, this::onCommand);
    }

    /** Рахунки, які заблокує запис (бюджет під-пачок); запис, що не розбирається, - порожньо. */
    Collection<UUID> accountsOf(ConsumerRecord<String, String> record) {
        try {
            return locks.accountsOf(mapper.readValue(record.value(), AccountCommand.class));
        } catch (JsonProcessingException | RuntimeException e) {
            return List.of();
        }
    }

    /** Рядки всіх команд пачки - наперед; запис, що не розбирається, тут пропускається (його відхилить onCommand). */
    void lockRows(List<ConsumerRecord<String, String>> records) {
        List<AccountCommand> commands = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                commands.add(mapper.readValue(record.value(), AccountCommand.class));
            } catch (JsonProcessingException | RuntimeException e) {
                // отруйний запис: пачка відкотиться на ньому і піде поодинці
            }
        }
        locks.lockFor(commands);
    }

    void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
        AccountCommand command = mapper.readValue(record.value(), AccountCommand.class);

        Set<ConstraintViolation<AccountCommand>> violations = validator.validate(command);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // отруйне повідомлення -> одразу в DLT
        }

        CommandResult result = handler.handle(command);
        log.debug("{} {} (partition={}, offset={}) -> {}", command.commandType(), command.commandId(),
                record.partition(), record.offset(), result);
    }
}
