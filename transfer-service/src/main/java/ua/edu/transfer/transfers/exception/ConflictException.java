package ua.edu.transfer.transfers.exception;

/** Конфлікт зі станом ресурсу або повторне використання Idempotency-Key з іншим запитом -> HTTP 409. */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) {
        super(message);
    }
}
