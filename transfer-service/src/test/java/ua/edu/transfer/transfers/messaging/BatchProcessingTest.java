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

    private static List<ConsumerRecord<String, String>> records(int n) {
        List<ConsumerRecord<String, String>> list = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            list.add(new ConsumerRecord<>("t", 0, i, "k" + i, "v" + i));
        }
        return list;
    }

    @Test
    void wholeBatchInOneTransaction() {
        batch.process(records(5), r -> handled.add(r.offset()));

        assertThat(handled).containsExactly(0L, 1L, 2L, 3L, 4L);
        verify(txManager, times(1)).getTransaction(any());
        verify(txManager, times(1)).commit(any());
    }

    @Test
    void poisonRecord_rollsTheBatchBack_commitsTheRecordsBeforeIt_andReportsItsIndex() {
        List<ConsumerRecord<String, String>> recs = records(5);

        BatchListenerFailedException e = catchThrowableOfType(() -> batch.process(recs, r -> {
            if (r.offset() == 2) {
                throw new JsonParseException(null, "bad payload");   // перевірений виняток, як від ObjectMapper
            }
            handled.add(r.offset());
        }), BatchListenerFailedException.class);

        assertThat(e.getIndex()).isEqualTo(2);
        assertThat(e.getCause()).isInstanceOf(JsonParseException.class);   // класифікація «не повторювати -> DLT»
        // спроба пачкою (0, 1, далі збій -> відкіт), потім поодинці 0 і 1 у власних транзакціях; 3 і 4 не чіпаємо
        assertThat(handled).containsExactly(0L, 1L, 0L, 1L);
        verify(txManager, times(2)).rollback(any());                     // пачка і сам отруйний запис
        verify(txManager, times(2)).commit(any());                       // записи 0 і 1
    }

    @Test
    void singleRecord_isProcessedOnceInItsOwnTransaction() {
        batch.process(records(1), r -> handled.add(r.offset()));
        assertThat(handled).containsExactly(0L);
        verify(txManager, times(1)).commit(any());
    }
}
