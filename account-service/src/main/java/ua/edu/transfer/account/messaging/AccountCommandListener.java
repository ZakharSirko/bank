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
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.CommandResult;

import java.util.Set;

/**
 * Споживач команд саги. At-least-once: офсет комітиться після повернення методу;
 * повторна доставка безпечна завдяки processed_messages (дедуплікація за commandId).
 */
@Component
public class AccountCommandListener {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final Validator validator;

    public AccountCommandListener(AccountCommandHandler handler, ObjectMapper mapper, Validator validator) {
        this.handler = handler;
        this.mapper = mapper;
        this.validator = validator;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}",
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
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
