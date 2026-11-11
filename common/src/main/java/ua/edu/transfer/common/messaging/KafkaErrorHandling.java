package ua.edu.transfer.common.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.validation.ConstraintViolationException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;

/**
 * The listener error handling of every service, in one place:
 * <ul>
 *   <li><b>the database is unavailable</b> (no connection, server shutting down): retried without limit, backoff
 *       0.5 s doubling up to 30 s. The partition waits for the database instead of sending its records to the DLT
 *       after a few seconds: a reply in the DLT is lost for good and leaves its saga to an operator;</li>
 *   <li><b>poison</b> (broken JSON, failed validation, {@link PoisonRecordException}, and the service's own extra
 *       types): straight to the DLT, no retries;</li>
 *   <li><b>anything else</b> (lock timeouts, unexpected errors): 4 retries, 0.5 s doubling up to 5 s, then the DLT.</li>
 * </ul>
 */
public final class KafkaErrorHandling {

    private KafkaErrorHandling() {
    }

    @SafeVarargs
    public static DefaultErrorHandler errorHandler(KafkaOperations<?, ?> template,
                                                   Class<? extends Exception>... morePoison) {
        ExponentialBackOffWithMaxRetries limited = new ExponentialBackOffWithMaxRetries(4);
        limited.setInitialInterval(500);
        limited.setMultiplier(2.0);
        limited.setMaxInterval(5_000);
        ExponentialBackOff unlimited = new ExponentialBackOff(500, 2.0);
        unlimited.setMaxInterval(30_000); // max elapsed time: unlimited (default)

        DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), limited);
        handler.setBackOffFunction((record, exception) -> databaseUnavailable(exception) ? unlimited : null);
        handler.addNotRetryableExceptions(JsonProcessingException.class, ConstraintViolationException.class,
                PoisonRecordException.class);
        if (morePoison.length > 0) {
            handler.addNotRetryableExceptions(morePoison);
        }
        return handler;
    }

    /** The database cannot be reached: a connection failure, or a resource failure of the data access layer. */
    public static boolean databaseUnavailable(Throwable throwable) {
        if (isConnectionFailure(throwable)) {
            return true;
        }
        if (poolExhausted(throwable)) {
            return false; // CannotGetJdbcConnectionException is a DataAccessResourceFailureException too
        }
        for (Throwable cause = throwable; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof DataAccessResourceFailureException) {
                return true;
            }
        }
        return false;
    }

    /** Hikari's timeout with no connection error behind it: the pool ran out of connections (a live database). */
    private static boolean poolExhausted(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof SQLTransientConnectionException timeout && timeout.getCause() == null
                    && timeout.getSQLState() == null) {
                return true;
            }
        }
        return false;
    }

    /**
     * The database could not be reached (as opposed to a query or business error). A pool that only ran out of
     * connections (Hikari's timeout without a connection error behind it) is overload of a live database, not an
     * outage.
     */
    public static boolean isConnectionFailure(Throwable throwable) {
        if (poolExhausted(throwable)) {
            return false;
        }
        for (Throwable cause = throwable; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof CannotGetJdbcConnectionException || cause instanceof CannotCreateTransactionException
                    || cause instanceof SQLTransientConnectionException || cause instanceof ConnectException
                    || cause instanceof SocketTimeoutException) {
                return true;
            }
            if (cause instanceof SQLException sql && sql.getSQLState() != null
                    && (sql.getSQLState().startsWith("08") || sql.getSQLState().startsWith("57P"))) {
                return true; // connection exception, server shutting down
            }
        }
        return false;
    }
}
