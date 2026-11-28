package ua.edu.transfer.history.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.history.dto.IngestResult;
import ua.edu.transfer.history.dto.IngestTransactionRequest;
import ua.edu.transfer.history.service.TransactionService;

import java.util.Set;

/**
 * At-least-once consumer: the offset commits after the method returns. Redelivery is safe because
 * TransactionService.ingest is idempotent by the unique eventId.
 */
@Component
public class TransactionEventListener {

    private static final Logger log = LoggerFactory.getLogger(TransactionEventListener.class);

    private final TransactionService service;
    private final ObjectMapper mapper;
    private final Validator validator;
    /** bank.messages.duplicates{consumer=transaction-history}: duplicates are counted, logged at DEBUG */
    private final Counter duplicates;

    public TransactionEventListener(TransactionService service, ObjectMapper mapper, Validator validator,
                                    ObjectProvider<MeterRegistry> registry) {
        MeterRegistry meters = registry.getIfAvailable();
        this.duplicates = meters == null ? null : Counter.builder("bank.messages.duplicates")
                .description("Messages skipped as already processed (redelivery, retries)")
                .tag("consumer", "transaction-history").register(meters);
        this.service = service;
        this.mapper = mapper;
        this.validator = validator;
    }

    @KafkaListener(topics = "${app.kafka.topics.transaction-events}")
    public void onMessage(ConsumerRecord<String, String> record) throws JsonProcessingException {
        IngestTransactionRequest request = mapper.readValue(record.value(), IngestTransactionRequest.class);

        Set<ConstraintViolation<IngestTransactionRequest>> violations = validator.validate(request);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        IngestResult result = service.ingest(request);
        if (result.created()) {
            log.debug("Recorded eventId={} partition={} offset={}", request.eventId(), record.partition(), record.offset());
        } else {
            if (duplicates != null) {
                duplicates.increment();
            }
            log.debug("Duplicate eventId={} skipped (partition={} offset={})",
                    request.eventId(), record.partition(), record.offset());
        }
    }
}