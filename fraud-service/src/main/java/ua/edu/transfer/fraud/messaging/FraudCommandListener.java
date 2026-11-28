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
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.fraud.service.FraudCheckService;

import java.util.List;
import java.util.Set;

/**
 * Consumer of fraud commands (fraud.commands), at-least-once: the offset commits after processing; processed_messages
 * drops duplicates.
 */
@Component
public class FraudCommandListener {

    private static final Logger log = LoggerFactory.getLogger(FraudCommandListener.class);

    private final FraudCheckService service;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;

    public FraudCommandListener(FraudCheckService service, ObjectMapper mapper, Validator validator, BatchProcessing batch) {
        this.service = service;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
    }

    // batches: checks of different transfers write different rows, so a batch is one transaction (BatchProcessing)
    @KafkaListener(topics = "${app.kafka.topics.fraud-commands}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.listeners.enabled:true}",
            concurrency = "${app.kafka.listener-concurrency.commands:${spring.kafka.listener.concurrency:8}}")
    public void onCommands(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::onCommand);
    }

    private void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
        FraudCommand command = mapper.readValue(record.value(), FraudCommand.class);
        Set<ConstraintViolation<FraudCommand>> violations = validator.validate(command);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }
        if (!FraudCommand.CHECK_FRAUD.equals(command.commandType())) {
            log.info("Ignoring unsupported command '{}' for transfer {}", command.commandType(), command.transferId());
            return;
        }
        service.check(command);
    }
}
