package ua.edu.transfer.transfers.exception;

/** Забагато саг чекають на учасників (transfer.saga.max-in-flight): новий переказ не приймаємо -> HTTP 429. */
public class SagaOverloadedException extends RuntimeException {
    public SagaOverloadedException(String message) {
        super(message);
    }
}
