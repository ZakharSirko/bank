package ua.edu.transfer.common.web.error;

/** The request is well-formed but its values are not acceptable (beyond what bean validation checks): HTTP 400. */
public class InvalidRequestException extends RuntimeException {

    public InvalidRequestException(String message) {
        super(message);
    }
}
