package ua.edu.transfer.common.web.error;

/** A business rule is violated by the current state of the resource: HTTP 409. */
public class ConflictException extends RuntimeException {

    public ConflictException(String message) {
        super(message);
    }
}
