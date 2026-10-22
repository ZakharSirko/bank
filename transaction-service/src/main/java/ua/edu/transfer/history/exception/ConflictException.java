package ua.edu.transfer.history.exception;

/**Resource state conflict, for example, reusing an eventId with different content. -> HTTP 409. */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }
}
