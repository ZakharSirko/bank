package ua.edu.transfer.account.exception;

/** Порушення бізнес-правила відносно поточного стану ресурсу -> HTTP 409. */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }
}
