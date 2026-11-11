package ua.edu.transfer.common.messaging;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.listener.DefaultErrorHandler;

import java.net.ConnectException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Which failures wait for the database without limit, which are poison, which get the few ordinary retries. */
class KafkaErrorHandlingTest {

    @Test
    void anUnreachableDatabase_isUnavailable_alsoBehindABatchFailure() {
        Exception refused = new CannotGetJdbcConnectionException("no connection",
                new SQLException("Connection refused", "08001", new ConnectException("refused")));
        assertThat(KafkaErrorHandling.databaseUnavailable(refused)).isTrue();
        assertThat(KafkaErrorHandling.databaseUnavailable(new BatchListenerFailedException("record 3", refused, 3))).isTrue();
        assertThat(KafkaErrorHandling.databaseUnavailable(new DataAccessResourceFailureException("mongo down"))).isTrue();
    }

    @Test
    void businessErrorsAndAnExhaustedPool_areNotUnavailability() {
        assertThat(KafkaErrorHandling.databaseUnavailable(new IllegalStateException("insufficient funds"))).isFalse();
        assertThat(KafkaErrorHandling.databaseUnavailable(new CannotGetJdbcConnectionException("pool",
                new SQLTransientConnectionException("Connection is not available, request timed out")))).isFalse();
        assertThat(KafkaErrorHandling.databaseUnavailable(new PoisonRecordException("cannot be routed"))).isFalse();
    }

    @Test
    void poisonGoesStraightToTheDlt() {
        DefaultErrorHandler handler = KafkaErrorHandling.errorHandler(mock(KafkaOperations.class),
                UnsupportedOperationException.class);
        // removeClassification returns the previous classification: false = not retryable
        assertThat(handler.removeClassification(PoisonRecordException.class)).isFalse();
        assertThat(handler.removeClassification(UnsupportedOperationException.class)).isFalse();
        assertThat(handler.removeClassification(com.fasterxml.jackson.core.JsonProcessingException.class)).isFalse();
    }
}
