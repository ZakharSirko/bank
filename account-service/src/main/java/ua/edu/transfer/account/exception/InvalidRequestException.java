package ua.edu.transfer.account.exception;

/** Семантично некоректний запит, який не ловить Bean Validation -> HTTP 400. */
public class InvalidRequestException extends RuntimeException {
    public InvalidRequestException(String message) {
        super(message);
    }
}
