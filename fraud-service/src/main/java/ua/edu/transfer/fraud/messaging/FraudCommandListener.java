package ua.edu.transfer.fraud.messaging;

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
import ua.edu.transfer.fraud.service.FraudCheckService;

import java.util.Set;

/**
 * Споживач команд антифроду (fraud.commands). At-least-once: офсет комітиться після обробки;
 * дублікати відкидає processed_messages.
 */
@Component
public class FraudCommandListener {

    private static final Logger log = LoggerFactory.getLogger(FraudCommandListener.class);

    private final FraudCheckService service;
    private final ObjectMapper mapper;
    private final Validator validator;

    public FraudCommandListener(FraudCheckService service, ObjectMapper mapper, Validator validator) {
        this.service = service;
        this.mapper = mapper;
        this.validator = validator;
    }

    @KafkaListener(topics = "${app.kafka.topics.fraud-commands}",
            autoStartup = "${app.kafka.listeners.enabled:true}")
    public void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
        FraudCommand command = mapper.readValue(record.value(), FraudCommand.class);
        Set<ConstraintViolation<FraudCommand>> violations = validator.validate(command);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // отруйне повідомлення -> одразу в DLT
        }
        if (!FraudCommand.CHECK_FRAUD.equals(command.commandType())) {
            log.info("Ignoring unsupported command '{}' for transfer {}", command.commandType(), command.transferId());
            return;
        }
        service.check(command);
    }
}
