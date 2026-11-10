package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import ua.edu.transfer.account.sharding.ShardContext;
import ua.edu.transfer.account.sharding.ShardUnavailableException;
import ua.edu.transfer.account.sharding.Shards;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Account budget of a batch: sub-batches, each its own transaction; record order and the failing record's index are global.
 */
class BatchProcessingTest {

    private static final UUID ACCOUNT_A = UUID.randomUUID();
    private static final UUID ACCOUNT_B = UUID.randomUUID();
    private static final UUID ACCOUNT_C = UUID.randomUUID();
    private static final UUID ACCOUNT_D = UUID.randomUUID();

    private final PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
    private final List<Long> handled = new ArrayList<>();
    private final List<List<Long>> locked = new ArrayList<>();

    @BeforeEach
    void setUp() {
        when(txManager.getTransaction(any())).thenAnswer(inv -> new SimpleTransactionStatus());
    }

    /** offset -> accounts of the record: 0:A 1:A,B 2:C 3:A 4:D 5:B,D */
    private static final Map<Long, List<UUID>> ACCOUNTS = Map.of(
            0L, List.of(ACCOUNT_A), 1L, List.of(ACCOUNT_A, ACCOUNT_B), 2L, List.of(ACCOUNT_C), 3L, List.of(ACCOUNT_A),
                    4L, List.of(ACCOUNT_D), 5L, List.of(ACCOUNT_B, ACCOUNT_D));

    private static List<ConsumerRecord<String, String>> records() {
        List<ConsumerRecord<String, String>> list = new ArrayList<>();
        for (long index = 0; index < ACCOUNTS.size(); index++) {
            list.add(new ConsumerRecord<>("t", 0, index, "k" + index, "v" + index));
        }
        return list;
    }

    private static Collection<UUID> accounts(ConsumerRecord<String, String> record) {
        return ACCOUNTS.get(record.offset());
    }

    private BatchProcessing.BatchLock lockRecorder() {
        return records -> locked.add(records.stream().map(ConsumerRecord::offset).toList());
    }

    @Test
    void withoutBudget_wholeBatchIsOneTransaction() {
        new BatchProcessing(txManager, 0).process(records(), BatchProcessingTest::accounts, lockRecorder(),
                record -> handled.add(record.offset()));

        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        assertThat(locked).containsExactly(List.of(0L, 1L, 2L, 3L, 4L, 5L));
        verify(txManager, times(1)).commit(any());
    }

    @Test
    void budget_splitsIntoSubBatchesInRecordOrder() {
        // budget 3: {A,B,C} for 0-3 (record 4 would add D), then {D,B} for 4-5
        new BatchProcessing(txManager, 3).process(records(), BatchProcessingTest::accounts, lockRecorder(),
                record -> handled.add(record.offset()));

        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        assertThat(locked).containsExactly(List.of(0L, 1L, 2L, 3L), List.of(4L, 5L));
        verify(txManager, times(2)).commit(any());
    }

    @Test
    void recordWithMoreAccountsThanTheBudget_goesAlone() {
        new BatchProcessing(txManager, 1).process(records(), BatchProcessingTest::accounts, lockRecorder(),
                record -> handled.add(record.offset()));

        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        // 0:{A}; 1:{A,B} is over budget but alone; then each record alone (a one-record sub-batch, no up-front locking)
        verify(txManager, times(6)).commit(any());
    }

    @Test
    void failureInTheSecondSubBatch_reportsItsIndexInTheWholeBatch_andKeepsTheFirstCommitted() {
        BatchListenerFailedException failure = catchThrowableOfType(() -> new BatchProcessing(txManager, 3).process(records(),
                BatchProcessingTest::accounts, lockRecorder(), record -> {
                    if (record.offset() == 5) {
                        throw new IllegalArgumentException("poison");
                    }
                    handled.add(record.offset());
                }), BatchListenerFailedException.class);

        assertThat(failure.getIndex()).isEqualTo(5);
        // the first sub-batch (0-3) committed in one transaction; the second rolled back and went record by record: 4 committed, 5 failed
        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L, 4L);
        assertThat(locked).containsExactly(List.of(0L, 1L, 2L, 3L), List.of(4L, 5L));
    }

    // ---- sharding: records grouped by shard, each group in its shard's transactions ----

    private final Shards twoShards = new Shards(true, List.of("jdbc:shard0", "jdbc:shard1"));

    @Test
    void shards_recordsAreGroupedByShard_inRecordOrderWithinEachGroup() {
        List<Integer> contexts = new ArrayList<>();
        new BatchProcessing(txManager, 0, twoShards).process(records(), record -> (int) (record.offset() % 2),
                BatchProcessingTest::accounts, lockRecorder(), record -> {
                    handled.add(record.offset());
                    contexts.add(ShardContext.current());
                });

        assertThat(handled).containsExactly(0L, 2L, 4L, 1L, 3L, 5L);
        assertThat(contexts).containsExactly(0, 0, 0, 1, 1, 1);
        assertThat(locked).containsExactly(List.of(0L, 2L, 4L), List.of(1L, 3L, 5L));
        verify(txManager, times(2)).commit(any());
    }

    @Test
    void shards_aMultiShardRecordRunsAlone_outsideAnyTransactionAndShard() {
        List<Integer> contexts = new ArrayList<>();
        new BatchProcessing(txManager, 0, twoShards).process(records(),
                record -> record.offset() == 2 ? BatchProcessing.MULTI_SHARD : 0, BatchProcessingTest::accounts,
                lockRecorder(), record -> {
                    handled.add(record.offset());
                    contexts.add(ShardContext.current());
                });

        assertThat(handled).containsExactly(0L, 1L, 3L, 4L, 5L, 2L);
        assertThat(contexts).containsExactly(0, 0, 0, 0, 0, null);
        verify(txManager, times(1)).commit(any());
    }

    /**
     * A failure in one shard's group stops only that group: the other shard's records are still processed (a shard
     * whose database is down does not hold back the others), and the reported index is the first record not processed,
     * so every record before it is done when the error handler commits it.
     */
    @Test
    void shards_failureInOneShard_stopsOnlyThatShard_andReportsTheFirstRecordNotProcessed() {
        // shards by offset: 0:1 1:0 2:1 3:0 4:0 5:1 -> groups shard 1 [0, 2, 5], shard 0 [1, 3, 4]
        Map<Long, Integer> shardOf = Map.of(0L, 1, 1L, 0, 2L, 1, 3L, 0, 4L, 0, 5L, 1);
        BatchListenerFailedException failure = catchThrowableOfType(() -> new BatchProcessing(txManager, 0, twoShards)
                .process(records(), record -> shardOf.get(record.offset()), BatchProcessingTest::accounts, lockRecorder(),
                        record -> {
                            if (record.offset() == 2) {
                                throw new IllegalArgumentException("poison");
                            }
                            handled.add(record.offset());
                        }), BatchListenerFailedException.class);

        assertThat(failure.getIndex()).isEqualTo(2);
        // the shard-1 batch rolled back after 0; one by one: 0 committed, 2 failed, 5 left for the retry;
        // the shard-0 group [1, 3, 4] is processed all the same
        assertThat(handled).containsExactly(0L, 0L, 1L, 3L, 4L);
    }

    @Test
    void shards_multiShardRecordsGoTogetherToTheGroupHandler_andOneByOneWhenItFails() {
        List<List<Long>> groups = new ArrayList<>();
        BatchProcessing.RecordShard shardOf = record -> record.offset() % 2 == 1 ? BatchProcessing.MULTI_SHARD : 0;
        new BatchProcessing(txManager, 0, twoShards).process(records(), shardOf, BatchProcessingTest::accounts,
                lockRecorder(), record -> handled.add(record.offset()),
                (records, firstStepDone) -> groups.add(records.stream().map(ConsumerRecord::offset).toList()));
        assertThat(groups).containsExactly(List.of(1L, 3L, 5L));
        assertThat(handled).containsExactly(0L, 2L, 4L);

        handled.clear();
        new BatchProcessing(txManager, 0, twoShards).process(records(), shardOf, BatchProcessingTest::accounts,
                lockRecorder(), record -> handled.add(record.offset()), (records, firstStepDone) -> {
                    throw new IllegalStateException("group failed");
                });
        assertThat(handled).containsExactly(0L, 2L, 4L, 1L, 3L, 5L);
    }

    /**
     * The first step of a multi-shard record (the cross-shard credit's claim) commits with the batch's transaction of
     * its shard; the multi-shard handler is told so. Without a batch transaction of that shard it is not carried.
     */
    @Test
    void shards_firstStepOfAMultiShardRecord_ridesAlongWithItsShardsGroupTransaction() {
        // 1 and 4 are multi-shard; 1's first step belongs to shard 0 (group [0, 2, 3]), 4's to shard 1 (no group)
        BatchProcessing.RecordShard shardOf = record -> record.offset() == 1 || record.offset() == 4
                ? BatchProcessing.MULTI_SHARD : 0;
        List<String> steps = new ArrayList<>();
        List<List<Boolean>> told = new ArrayList<>();
        new BatchProcessing(txManager, 0, twoShards).process(records(), shardOf, BatchProcessingTest::accounts,
                lockRecorder(), record -> handled.add(record.offset()),
                (records, firstStepDone) -> told.add(firstStepDone),
                new BatchProcessing.MultiShardFirstStep() {
                    @Override
                    public int shardOf(ConsumerRecord<String, String> record) {
                        return record.offset() == 1 ? 0 : 1;
                    }

                    @Override
                    public boolean run(ConsumerRecord<String, String> record) {
                        steps.add(record.offset() + "@" + ShardContext.current());
                        return true;
                    }
                });

        assertThat(handled).containsExactly(0L, 2L, 3L, 5L);
        assertThat(steps).containsExactly("1@0");
        assertThat(told).containsExactly(List.of(true, false));
        verify(txManager, times(1)).commit(any()); // the shard-0 group, with record 1's first step in it
    }

    /**
     * Sharding with parking: a record whose shard is unreachable is parked, so are the rest of that shard's records
     * (without trying them), and the batch completes: the other shard's records are not held up by retries.
     */
    @Test
    void shards_recordsOfAnUnreachableShard_areParked_andTheBatchCompletes() {
        List<Long> parked = new ArrayList<>();
        List<Long> tried = new ArrayList<>();
        new BatchProcessing(txManager, 0, twoShards).process(records(), record -> (int) (record.offset() % 2),
                BatchProcessingTest::accounts, lockRecorder(), record -> {
                    tried.add(record.offset());
                    if (record.offset() % 2 == 1) {
                        throw new ShardUnavailableException(1);
                    }
                    handled.add(record.offset());
                }, null, null, record -> parked.add(record.offset()));

        assertThat(handled).containsExactly(0L, 2L, 4L);
        assertThat(parked).containsExactly(1L, 3L, 5L);
        // shard 1: the batch attempt fails on record 1, then record 1 alone; 3 and 5 are parked without a try
        assertThat(tried).containsExactly(0L, 2L, 4L, 1L, 1L);
    }

    /** Only an unreachable shard parks: any other failure is reported as before (retry, then the DLT). */
    @Test
    void shards_otherFailures_areNotParked() {
        List<Long> parked = new ArrayList<>();
        BatchListenerFailedException failure = catchThrowableOfType(() -> new BatchProcessing(txManager, 0, twoShards)
                .process(records(), record -> (int) (record.offset() % 2), BatchProcessingTest::accounts, lockRecorder(),
                        record -> {
                            if (record.offset() == 3) {
                                throw new IllegalArgumentException("poison");
                            }
                            handled.add(record.offset());
                        }, null, null, record -> parked.add(record.offset())), BatchListenerFailedException.class);

        assertThat(failure.getIndex()).isEqualTo(3);
        assertThat(parked).isEmpty();
    }
}
