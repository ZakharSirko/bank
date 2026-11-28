package ua.edu.transfer.common.messaging;

/**
 * A record that can never be processed, whatever is retried (it cannot be routed, refers to data that cannot exist):
 * the error handler sends it to the dead-letter topic at once instead of retrying it.
 */
public class PoisonRecordException extends RuntimeException {

    public PoisonRecordException(String message) {
        super(message);
    }

    public PoisonRecordException(String message, Throwable cause) {
        super(message, cause);
    }
}
