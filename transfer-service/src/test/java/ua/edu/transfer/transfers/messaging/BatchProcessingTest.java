package ua.edu.transfer.transfers.messaging;

import com.fasterxml.jackson.core.JsonParseException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class BatchProcessingTest {

    private final PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
    private final BatchProcessing batch = new BatchProcessing(txManager);
    private final List<Long> handled = new ArrayList<>();

    @BeforeEach
    void setUp() {
        when(txManager.getTransaction(any())).thenAnswer(inv -> new SimpleTransactionStatus());
    }

    private static List<ConsumerRecord<String, String>> records(int count) {
        List<ConsumerRecord<String, String>> list = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            list.add(new ConsumerRecord<>("t", 0, index, "k" + index, "v" + index));
        }
        return list;
    }

    @Test
    void wholeBatchInOneTransaction() {
        batch.process(records(5), record -> handled.add(record.offset()));

        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L);
        verify(txManager, times(1)).getTransaction(any());
        verify(txManager, times(1)).commit(any());
    }

    @Test
    void poisonRecord_rollsTheBatchBack_commitsTheRecordsBeforeIt_andReportsItsIndex() {
        List<ConsumerRecord<String, String>> recs = records(5);

        BatchListenerFailedException failure = catchThrowableOfType(() -> batch.process(recs, record -> {
            if (record.offset() == 2) {
                throw new JsonParseException(null, "bad payload");   // a checked exception, as from ObjectMapper
            }
            handled.add(record.offset());
        }), BatchListenerFailedException.class);

        assertThat(failure.getIndex()).isEqualTo(2);
        assertThat(failure.getCause()).isInstanceOf(JsonParseException.class);   // classified as "do not retry -> DLT"
        // a batch attempt (0, 1, then the failure -> rollback), then 0 and 1 alone in their own transactions; 3 and 4 untouched
        assertThat(handled).containsExactly(0L, 1L, 0L, 1L);
        verify(txManager, times(2)).rollback(any());                     // the batch and the poison record itself
        verify(txManager, times(2)).commit(any());                       // records 0 and 1
    }

    @Test
    void singleRecord_isProcessedOnceInItsOwnTransaction() {
        batch.process(records(1), record -> handled.add(record.offset()));
        assertThat(handled).containsExactly(0L);
        verify(txManager, times(1)).commit(any());
    }
}
