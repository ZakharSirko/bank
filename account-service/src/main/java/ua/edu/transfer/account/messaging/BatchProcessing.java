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
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
 * <b>Shards</b> (with sharding, {@link RecordShard}): a transaction belongs to one shard's database, so the records are
 * first grouped by shard (keeping their order within a group; records whose order matters - steps on one account or one
 * transfer - are in the same shard), and each group is split by the budget as above. A record whose step spans shards
 * ({@link #MULTI_SHARD}) runs outside any transaction: its step orchestrates its own per-shard transactions; such
 * records of one batch go together to a {@link MultiShardHandler} when one is given (one record at a time if it fails),
 * after the shard groups, and a {@link MultiShardFirstStep} (the cross-shard credit's claim in the sender's shard)
 * commits within the batch's transaction of that shard when there is one.
 * Without sharding every record is in shard 0 and nothing changes.
 * <p>
 * If any record fails, the (sub-)batch transaction rolls back completely and its records are processed one by one, each
 * in its own transaction. Successful ones commit; the first failing one throws {@link BatchListenerFailedException} with
 * its index in the whole received batch, so the error handler commits offsets before it and retries (or dead-letters)
 * only that record. With groups a failure stops only its own group (shard): the other shards' records are still
 * processed, so a shard whose database is down does not hold back the others; the index reported is the first record
 * not processed, and records after it that are done come again and are skipped as duplicates.
 */
@Component
public class BatchProcessing {

    private static final Logger log = LoggerFactory.getLogger(BatchProcessing.class);

    /** The record's step spans shards: processed alone, outside a batch transaction. */
    public static final int MULTI_SHARD = -1;

    private final TransactionTemplate tx;
    private final int maxDistinctAccounts;
    private final Shards shards;

    public BatchProcessing(PlatformTransactionManager transactionManager) {
        this(transactionManager, 0);
    }

    public BatchProcessing(PlatformTransactionManager transactionManager, int maxDistinctAccounts) {
        this(transactionManager, maxDistinctAccounts, Shards.single());
    }

    @Autowired
    public BatchProcessing(PlatformTransactionManager transactionManager,
                           @Value("${app.saga.batch.max-distinct-accounts:0}") int maxDistinctAccounts, Shards shards) {
        this.tx = new TransactionTemplate(transactionManager);
        this.maxDistinctAccounts = maxDistinctAccounts;
        this.shards = shards;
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

    /**
     * Several multi-shard records at once (they orchestrate their own transactions); any failure: one by one.
     * firstStepDone: per record, whether its {@link MultiShardFirstStep} already committed with a shard group.
     */
    @FunctionalInterface
    public interface MultiShardHandler {
        void handle(List<ConsumerRecord<String, String>> records, List<Boolean> firstStepDone) throws Exception;
    }

    /**
     * The first step of a multi-shard record when it is a write in one shard (the cross-shard credit's claim): it can
     * commit together with that shard's group of the same batch instead of in a transaction of its own.
     */
    public interface MultiShardFirstStep {
        /** The shard whose transaction may carry the step, or {@link #MULTI_SHARD} for none. */
        int shardOf(ConsumerRecord<String, String> record);

        /** Runs inside that shard's group transaction; true: done, the record's own transaction for it is skipped. */
        boolean run(ConsumerRecord<String, String> record) throws Exception;
    }

    /**
     * Sets aside a record whose shard cannot be reached right now (sharding; {@link ShardParking}): it is done for this
     * batch, so the batch commits and the other shards' records are not held up by retries of a database that is down.
     */
    @FunctionalInterface
    public interface Parking {
        void park(ConsumerRecord<String, String> record) throws Exception;
    }

    /** The shard whose database the record's step uses, or {@link #MULTI_SHARD}. */
    @FunctionalInterface
    public interface RecordShard {
        int of(ConsumerRecord<String, String> record);
    }

    public void process(List<ConsumerRecord<String, String>> records, BatchLock lock, RecordHandler handler) {
        process(records, record -> List.of(), lock, handler);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordAccounts accounts, BatchLock lock,
                        RecordHandler handler) {
        process(records, record -> 0, accounts, lock, handler);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordShard shardOf, RecordAccounts accounts,
                        BatchLock lock, RecordHandler handler) {
        process(records, shardOf, accounts, lock, handler, null);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordShard shardOf, RecordAccounts accounts,
                        BatchLock lock, RecordHandler handler, MultiShardHandler multiShardHandler) {
        process(records, shardOf, accounts, lock, handler, multiShardHandler, null);
    }

    public void process(List<ConsumerRecord<String, String>> records, RecordShard shardOf, RecordAccounts accounts,
                        BatchLock lock, RecordHandler handler, MultiShardHandler multiShardHandler,
                        MultiShardFirstStep firstStep) {
        process(records, shardOf, accounts, lock, handler, multiShardHandler, firstStep, null);
    }

    /**
     * @param parking null: a record that fails is reported (the error handler retries from it); otherwise a record that
     *                fails because its shard cannot be reached is parked, and so is the rest of that shard's group
     */
    public void process(List<ConsumerRecord<String, String>> records, RecordShard shardOf, RecordAccounts accounts,
                        BatchLock lock, RecordHandler handler, MultiShardHandler multiShardHandler,
                        MultiShardFirstStep firstStep, Parking parking) {
        Run run = new Run(records, handler, shardOf, firstStep, parking);
        Map<Integer, List<Integer>> groups = groups(records, run.shard);
        // multi-shard records last: their first steps can ride along with the shard groups' transactions
        List<Integer> multiShard = groups.remove(MULTI_SHARD);
        for (Map.Entry<Integer, List<Integer>> group : groups.entrySet()) {
            int shard = group.getKey();
            for (List<Integer> part : split(group.getValue(), records, accounts)) {
                if (run.failed(shard)) {
                    break; // the rest of a failing shard waits for the retry; the other shards go on
                }
                processPart(run, shard, part, lock);
            }
        }
        if (multiShard != null) {
            processMultiShard(run, multiShard, multiShardHandler);
        }
        run.throwFirstFailure();
    }

    /** Record indices by shard, groups in the order of their first record, records in their order. */
    private static Map<Integer, List<Integer>> groups(List<ConsumerRecord<String, String>> records, int[] shard) {
        Map<Integer, List<Integer>> groups = new LinkedHashMap<>();
        for (int index = 0; index < records.size(); index++) {
            groups.computeIfAbsent(shard[index], key -> new ArrayList<>()).add(index);
        }
        return groups;
    }

    /**
     * Sub-batches in record order: a new one starts when the next record would push the account count over the budget.
     */
    List<List<ConsumerRecord<String, String>>> split(List<ConsumerRecord<String, String>> records, RecordAccounts accounts) {
        List<Integer> all = new ArrayList<>();
        for (int index = 0; index < records.size(); index++) {
            all.add(index);
        }
        return split(all, records, accounts).stream().map(part -> part.stream().map(records::get).toList()).toList();
    }

    private List<List<Integer>> split(List<Integer> indices, List<ConsumerRecord<String, String>> records,
                                      RecordAccounts accounts) {
        if (maxDistinctAccounts <= 0 || indices.size() <= 1) {
            return List.of(indices);
        }
        List<List<Integer>> parts = new ArrayList<>();
        List<Integer> current = new ArrayList<>();
        Set<UUID> seen = new HashSet<>();
        for (int index : indices) {
            Collection<UUID> own = accounts.of(records.get(index));
            Set<UUID> union = new HashSet<>(seen);
            union.addAll(own);
            if (!current.isEmpty() && union.size() > maxDistinctAccounts) {
                parts.add(current);
                current = new ArrayList<>();
                union = new HashSet<>(own);
            }
            current.add(index);
            seen = union;
        }
        parts.add(current);
        return parts;
    }

    private static void processMultiShard(Run run, List<Integer> indices, MultiShardHandler multiShardHandler) {
        if (multiShardHandler != null && indices.size() > 1) {
            try {
                multiShardHandler.handle(indices.stream().map(run.records::get).toList(),
                        indices.stream().map(index -> run.firstStepDone[index]).toList());
                indices.forEach(index -> run.done[index] = true);
                return;
            } catch (Exception groupFailure) {
                // every step is idempotent: whatever the group committed is skipped when the records run one by one
                log.debug("Multi-shard group of {} records failed ({}), processing them one by one", indices.size(),
                        groupFailure.toString());
            }
        }
        for (int index : indices) {
            if (!run.processAlone(index)) {
                return;
            }
        }
    }

    private void processPart(Run run, int shard, List<Integer> part, BatchLock lock) {
        if (part.size() > 1 && !run.parked(shard)) {
            List<ConsumerRecord<String, String>> partRecords = part.stream().map(run.records::get).toList();
            List<Integer> firstSteps = run.takeFirstSteps(shard);
            List<Integer> carried = new ArrayList<>();
            try {
                shards.run(shard, () -> tx.executeWithoutResult(status -> {
                    carried.clear();
                    lock.lock(partRecords);
                    partRecords.forEach(record -> handle(run.handler, record));
                    for (int index : firstSteps) {
                        if (run.runFirstStep(index)) {
                            carried.add(index);
                        }
                    }
                }));
                part.forEach(index -> run.done[index] = true);
                carried.forEach(index -> run.firstStepDone[index] = true);
                return;
            } catch (RuntimeException batchFailure) {
                log.debug("Batch of {} records rolled back ({}), processing them one by one", part.size(),
                        batchFailure.toString());
            }
        }
        for (int index : part) {
            if (!run.processAlone(index)) {
                return;
            }
        }
    }

    /** One received batch: its records, which are done, and the per-record steps. */
    private final class Run {
        final List<ConsumerRecord<String, String>> records;
        final RecordHandler handler;
        final int[] shard;
        final boolean[] done;
        final MultiShardFirstStep firstStep;
        /** Multi-shard records whose first step may ride along with a group of that shard (taken once). */
        final Map<Integer, List<Integer>> firstSteps = new HashMap<>();
        final boolean[] firstStepDone;
        final Parking parking;
        /** Shards found unreachable in this batch: their later records are parked without trying them. */
        final Set<Integer> parkedShards = new HashSet<>();
        /** Groups (shards, or MULTI_SHARD) with a failed record: their later records are left for the retry. */
        final Set<Integer> failedGroups = new HashSet<>();
        int firstFailure = -1;
        RuntimeException firstCause;

        Run(List<ConsumerRecord<String, String>> records, RecordHandler handler, RecordShard shardOf,
            MultiShardFirstStep firstStep, Parking parking) {
            this.records = records;
            this.parking = parking;
            this.handler = handler;
            this.firstStep = firstStep;
            this.shard = new int[records.size()];
            this.done = new boolean[records.size()];
            this.firstStepDone = new boolean[records.size()];
            for (int index = 0; index < records.size(); index++) {
                shard[index] = shards.enabled() ? shardOf.of(records.get(index)) : 0;
                if (shard[index] == MULTI_SHARD && firstStep != null) {
                    int carrier = firstStep.shardOf(records.get(index));
                    if (carrier != MULTI_SHARD) {
                        firstSteps.computeIfAbsent(carrier, key -> new ArrayList<>()).add(index);
                    }
                }
            }
        }

        /** The record in its own transaction (or none, for a multi-shard step). @return false if it failed or was skipped */
        boolean processAlone(int index) {
            if (failed(shard[index])) {
                return false;
            }
            if (parked(shard[index])) {
                return park(index, null);
            }
            try {
                runOne(index);
                return true;
            } catch (RuntimeException exception) {
                if (parking != null && Shards.unreachable(exception)) {
                    if (shard[index] != MULTI_SHARD) {
                        parkedShards.add(shard[index]); // the rest of this shard's records follow without a try
                    }
                    return park(index, exception);
                }
                failedGroups.add(shard[index]);
                if (firstFailure < 0 || index < firstFailure) {
                    firstFailure = index;
                    firstCause = exception;
                }
                return false;
            }
        }

        List<Integer> takeFirstSteps(int carrier) {
            List<Integer> taken = firstSteps.remove(carrier);
            return taken == null ? List.of() : taken;
        }

        boolean runFirstStep(int index) {
            try {
                return firstStep.run(records.get(index));
            } catch (RuntimeException exception) {
                throw exception;
            } catch (Exception exception) {
                throw new RecordFailedException(exception);
            }
        }

        boolean parked(int group) {
            return parkedShards.contains(group);
        }

        /** Parks the record; if that fails too, it is a failure of the record like any other. */
        private boolean park(int index, RuntimeException cause) {
            ConsumerRecord<String, String> record = records.get(index);
            try {
                parking.park(record);
                done[index] = true;
                log.info("Record {}-{}@{} parked: its shard is unreachable ({})", record.topic(), record.partition(),
                        record.offset(), cause == null ? "shard " + shard[index] + " already failed in this batch" : cause.toString());
                return true;
            } catch (Exception parkingFailure) {
                failedGroups.add(shard[index]);
                if (firstFailure < 0 || index < firstFailure) {
                    firstFailure = index;
                    firstCause = cause != null ? cause : new IllegalStateException("parking failed", parkingFailure);
                }
                return false;
            }
        }

        boolean failed(int group) {
            return failedGroups.contains(group);
        }

        /**
         * After every group had its turn: the first failed record is reported. Every record before it is done (its own
         * group up to it, the other groups wholly or up to their own later failure); done records after it come again
         * and are skipped as duplicates.
         */
        void throwFirstFailure() {
            if (firstFailure >= 0) {
                throw failure(firstFailure, firstCause);
            }
        }

        private void runOne(int index) {
            ConsumerRecord<String, String> record = records.get(index);
            if (shard[index] == MULTI_SHARD) {
                handle(handler, record);
            } else {
                shards.run(shard[index], () -> tx.executeWithoutResult(status -> handle(handler, record)));
            }
            done[index] = true;
        }

        private BatchListenerFailedException failure(int index, RuntimeException exception) {
            ConsumerRecord<String, String> record = records.get(index);
            return new BatchListenerFailedException("Record " + record.topic() + "-" + record.partition() + "@"
                    + record.offset() + " failed", unwrap(exception), index);
        }
    }

    private static void handle(RecordHandler handler, ConsumerRecord<String, String> record) {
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
