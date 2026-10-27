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
 * v2 (хореографія): fraud-service реагує на TransferRequested перевіркою (ті самі правила й журнал перевірок) і
 * публікує рішення подією FraudApproved / FraudReview / FraudRejected у transfer.choreography.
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
            autoStartup = "${app.kafka.listeners.enabled:true}")
    public void onEvents(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::onEvent);
    }

    private void onEvent(ConsumerRecord<String, String> record) throws JsonProcessingException {
        ChoreographyEvent e = mapper.readValue(record.value(), ChoreographyEvent.class);
        if (!"TransferRequested".equals(e.eventType())) {
            return;
        }
        if (e.eventId() == null || e.transferId() == null || e.amount() == null
                || e.sourceAccountId() == null || e.destinationAccountId() == null) {
            throw new IllegalArgumentException("Incomplete TransferRequested event"); // -> DLT
        }
        FraudCommand command = new FraudCommand(
                UUID.nameUUIDFromBytes((e.eventId() + ":" + FraudCommand.CHECK_FRAUD).getBytes(StandardCharsets.UTF_8)),
                FraudCommand.CHECK_FRAUD, e.transferId(), e.sourceAccountId(), e.sourceAccountId(), e.destinationAccountId(),
                new FraudCommand.Amount(e.amount().value(), e.amount().currency()), 0, e.occurredAt(), e.initiatorId());
        service.check(command, true);
    }
}
