package ua.edu.transfer.fraud.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/**
 * Batch processing of Kafka records: all records of a batch in one transaction (one commit and fsync instead of N).
 * Per-record idempotency is unchanged: processed_messages is written in the same transaction.
 * <p>
 * If any record fails, the batch transaction rolls back completely and the records are processed one by one, each in its
 * own transaction. Successful ones commit; the first failing one throws {@link BatchListenerFailedException} with its
 * index, so the error handler commits offsets before it and retries (or dead-letters) only that record. A poison record
 * neither blocks nor rolls back the rest.
 * <p>
 * Only for listeners whose records do not compete for the same rows (transfer state, fraud checks).
 */
@Component
public class BatchProcessing {

    private static final Logger log = LoggerFactory.getLogger(BatchProcessing.class);

    private final TransactionTemplate tx;

    public BatchProcessing(PlatformTransactionManager transactionManager) {
        this.tx = new TransactionTemplate(transactionManager);
    }

    @FunctionalInterface
    public interface RecordHandler {
        void handle(ConsumerRecord<String, String> record) throws Exception;
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordHandler handler) {
        if (records.size() > 1) {
            try {
                tx.executeWithoutResult(status -> records.forEach(record -> run(handler, record)));
                return;
            } catch (RuntimeException batchFailure) {
                log.debug("Batch of {} records rolled back ({}), processing them one by one", records.size(),
                        batchFailure.toString());
            }
        }
        for (int index = 0; index < records.size(); index++) {
            ConsumerRecord<String, String> record = records.get(index);
            try {
                tx.executeWithoutResult(status -> run(handler, record));
            } catch (RuntimeException exception) {
                throw new BatchListenerFailedException("Record " + record.topic() + "-" + record.partition() + "@"
                        + record.offset() + " failed", unwrap(exception), index);
            }
        }
    }

    private static void run(RecordHandler handler, ConsumerRecord<String, String> record) {
        try {
            handler.handle(record);
        } catch (RuntimeException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new RecordFailedException(exception);
        }
    }

    private static Throwable unwrap(RuntimeException exception) {
        return exception instanceof RecordFailedException ? exception.getCause() : exception;
    }

    /**
     * A checked exception of the record handler (e.g. JsonProcessingException); kept as the cause for classification.
     */
    static final class RecordFailedException extends RuntimeException {
        RecordFailedException(Exception cause) {
            super(cause);
        }
    }
}
