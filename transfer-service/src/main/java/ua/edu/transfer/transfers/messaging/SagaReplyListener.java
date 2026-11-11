package ua.edu.transfer.transfers.messaging;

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
import ua.edu.transfer.transfers.saga.ChoreographyEvent;
import ua.edu.transfer.transfers.saga.HandleResult;
import ua.edu.transfer.transfers.saga.SagaMessageType;
import ua.edu.transfer.transfers.saga.TransferSagaService;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Consumer of participant replies, at-least-once: the offset commits after the method returns; redelivery is safe
 * because of processed_messages and the state guards in SagaTransitions.
 */
@Component
public class SagaReplyListener {

    private static final Logger log = LoggerFactory.getLogger(SagaReplyListener.class);

    private final TransferSagaService saga;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;

    public SagaReplyListener(TransferSagaService saga, ObjectMapper mapper, Validator validator, BatchProcessing batch) {
        this.saga = saga;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
    }

    // batches: replies of different transfers do not compete for rows, so a batch is one transaction (BatchProcessing)
    @KafkaListener(topics = "${app.kafka.topics.fraud-events}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            concurrency = "${app.kafka.listener-concurrency.fraud-events:${spring.kafka.listener.concurrency:8}}")
    public void onFraudEvents(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::process);
    }

    @KafkaListener(topics = "${app.kafka.topics.account-replies}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            concurrency = "${app.kafka.listener-concurrency.account-replies:${spring.kafka.listener.concurrency:8}}")
    public void onAccountReplies(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::process);
    }

    @KafkaListener(topics = "${app.kafka.topics.choreography}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            concurrency = "${app.kafka.listener-concurrency.choreography:${spring.kafka.listener.concurrency:8}}")
    public void onChoreographyEvents(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::onChoreographyEvent);
    }

    /**
     * v2: choreography participant events (transfer-service's own events, TransferRequested and Review*, are skipped).
     */
    private void onChoreographyEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent event = mapper.readValue(record.value(), ChoreographyEvent.class);
        if (event.eventId() == null || event.transferId() == null || event.eventType() == null) {
            throw new IllegalArgumentException("Choreography event without eventId/transferId/eventType"); // -> DLT
        }
        Optional<SagaMessageType> type = SagaMessageType.fromParticipantWire(event.eventType());
        if (type.isEmpty()) {
            return; // TransferRequested, ReviewApproved, ReviewRejected are our own events
        }
        HandleResult result = saga.handleChoreography(event.eventId(), event.transferId(), type.get(), event.reason());
        log.debug("{} {} for transfer {} -> {}", record.topic(), event.eventType(), event.transferId(), result);
    }

    private void process(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ReplyMessage message = mapper.readValue(record.value(), ReplyMessage.class);

        Set<ConstraintViolation<ReplyMessage>> violations = validator.validate(message);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }

        Optional<SagaMessageType> type = SagaMessageType.fromParticipantWire(message.eventType());
        if (type.isEmpty()) {
            log.info("Ignoring unsupported message type '{}' (topic={}, offset={})",
                    message.eventType(), record.topic(), record.offset());
            return;
        }

        HandleResult result = saga.handle(message.eventId(), message.transferId(), type.get(), message.reason(),
                message.causationId());
        log.debug("{} {} for transfer {} -> {}", record.topic(), message.eventType(), message.transferId(), result);
    }
}
