package ua.edu.transfer.transfers.exception;

import ua.edu.transfer.common.web.error.ServiceOverloadedException;
/** Забагато саг чекають на учасників (transfer.saga.max-in-flight): новий переказ не приймаємо -> HTTP 429. */
public class SagaOverloadedException extends ServiceOverloadedException {
    public SagaOverloadedException(String message) {
        super(message);
    }
}
