package ua.edu.transfer.fraud.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.fraud.service.FraudCheckService;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

/**
 * v2 (choreography): fraud-service answers TransferRequested with a check (same rules, same check log) and publishes the
 * decision as FraudApproved / FraudReview / FraudRejected on transfer.choreography.
 */
@Component
public class ChoreographyListener {

    private final FraudCheckService service;
    private final ObjectMapper mapper;
    private final BatchProcessing batch;

    public ChoreographyListener(FraudCheckService service, ObjectMapper mapper, BatchProcessing batch) {
        this.service = service;
        this.mapper = mapper;
        this.batch = batch;
    }

    @KafkaListener(topics = "${app.kafka.topics.choreography}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.listeners.enabled:true}",
            concurrency = "${app.kafka.listener-concurrency.choreography:${spring.kafka.listener.concurrency:8}}")
    public void onEvents(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::onEvent);
    }

    private void onEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent event = mapper.readValue(record.value(), ChoreographyEvent.class);
        if (!"TransferRequested".equals(event.eventType())) {
            return;
        }
        if (event.eventId() == null || event.transferId() == null || event.amount() == null
                || event.sourceAccountId() == null || event.destinationAccountId() == null) {
            throw new IllegalArgumentException("Incomplete TransferRequested event"); // -> DLT
        }
        FraudCommand command = new FraudCommand(
                UUID.nameUUIDFromBytes((event.eventId() + ":" + FraudCommand.CHECK_FRAUD).getBytes(StandardCharsets.UTF_8)),
                FraudCommand.CHECK_FRAUD, event.transferId(), event.sourceAccountId(), event.sourceAccountId(),
                        event.destinationAccountId(),
                new FraudCommand.Amount(event.amount().value(), event.amount().currency()), 0, event.occurredAt(), event.initiatorId());
        service.check(command, true);
    }
}
