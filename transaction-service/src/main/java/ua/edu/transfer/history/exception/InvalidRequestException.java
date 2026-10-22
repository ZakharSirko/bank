package ua.edu.transfer.history.exception;

/** Bean Validation -> HTTP 400. */
public class InvalidRequestException extends RuntimeException {
    public InvalidRequestException(String message) {
        super(message);
    }
}
