package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Batch processing of saga commands: all records of a batch in one transaction (one commit and WAL fsync instead of N).
 * Per-record idempotency is unchanged: processed_messages is written in the same transaction.
 * <p>
 * The batch transaction first locks everything its records will touch ({@link BatchLock}): accounts in one query in id
 * order, then the reservations in transfer-id order. Batches of different partitions (credits keyed by beneficiary,
 * releases by sender) would otherwise take the same accounts and reservations in different orders and deadlock. Records
 * inside the batch never wait for new locks: every row they need is already held.
 * <p>
 * <b>Account budget</b> (app.saga.batch.max-distinct-accounts, 0 = unlimited): the batch is split into sub-batches with at
 * most that many distinct accounts, each in its own transaction. Account locks are held only until the sub-batch commits,
 * so batches of other partitions wait less on shared (hot) accounts, at the cost of more commits. Record order is kept:
 * sub-batches run one after another on the same thread.
 * <p>
 * If any record fails, the (sub-)batch transaction rolls back completely and its records are processed one by one, each
 * in its own transaction. Successful ones commit; the first failing one throws {@link BatchListenerFailedException} with
 * its index in the whole received batch, so the error handler commits offsets before it and retries (or dead-letters)
 * only that record.
 */
@Component
public class BatchProcessing {

    private static final Logger log = LoggerFactory.getLogger(BatchProcessing.class);

    private final TransactionTemplate tx;
    private final int maxDistinctAccounts;

    public BatchProcessing(PlatformTransactionManager transactionManager) {
        this(transactionManager, 0);
    }

    @Autowired
    public BatchProcessing(PlatformTransactionManager transactionManager,
                           @Value("${app.saga.batch.max-distinct-accounts:0}") int maxDistinctAccounts) {
        this.tx = new TransactionTemplate(transactionManager);
        this.maxDistinctAccounts = maxDistinctAccounts;
    }

    @FunctionalInterface
    public interface RecordHandler {
        void handle(ConsumerRecord<String, String> record) throws Exception;
    }

    /** Locks the rows the batch will touch, in a stable order, before the first record, in the batch transaction. */
    @FunctionalInterface
    public interface BatchLock {
        void lock(List<ConsumerRecord<String, String>> records);
    }

    /** Accounts the record will lock (for the sub-batch budget); empty for a record that does not parse. */
    @FunctionalInterface
    public interface RecordAccounts {
        Collection<UUID> of(ConsumerRecord<String, String> record);
    }

    public void process(List<ConsumerRecord<String, String>> records, BatchLock lock, RecordHandler handler) {
        process(records, record -> List.of(), lock, handler);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordAccounts accounts, BatchLock lock,
                        RecordHandler handler) {
        int offset = 0;
        for (List<ConsumerRecord<String, String>> part : split(records, accounts)) {
            processPart(part, offset, lock, handler);
            offset += part.size();
        }
    }

    /**
     * Sub-batches in record order: a new one starts when the next record would push the account count over the budget.
     */
    List<List<ConsumerRecord<String, String>>> split(List<ConsumerRecord<String, String>> records, RecordAccounts accounts) {
        if (maxDistinctAccounts <= 0 || records.size() <= 1) {
            return List.of(records);
        }
        List<List<ConsumerRecord<String, String>>> parts = new ArrayList<>();
        List<ConsumerRecord<String, String>> current = new ArrayList<>();
        Set<UUID> seen = new HashSet<>();
        for (ConsumerRecord<String, String> record : records) {
            Collection<UUID> own = accounts.of(record);
            Set<UUID> union = new HashSet<>(seen);
            union.addAll(own);
            if (!current.isEmpty() && union.size() > maxDistinctAccounts) {
                parts.add(current);
                current = new ArrayList<>();
                union = new HashSet<>(own);
            }
            current.add(record);
            seen = union;
        }
        parts.add(current);
        return parts;
    }

    private void processPart(List<ConsumerRecord<String, String>> records, int offset, BatchLock lock,
                             RecordHandler handler) {
        if (records.size() > 1) {
            try {
                tx.executeWithoutResult(status -> {
                    lock.lock(records);
                    records.forEach(record -> run(handler, record));
                });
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
                        + record.offset() + " failed", unwrap(exception), offset + index);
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
