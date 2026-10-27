package ua.edu.transfer.account.messaging;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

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
}
