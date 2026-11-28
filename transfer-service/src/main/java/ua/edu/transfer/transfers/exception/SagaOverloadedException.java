package ua.edu.transfer.transfers.exception;

import ua.edu.transfer.common.web.error.ServiceOverloadedException;
/** Too many sagas are waiting for participants (transfer.saga.max-in-flight): a new transfer is refused with 429. */
public class SagaOverloadedException extends ServiceOverloadedException {
    public SagaOverloadedException(String message) {
        super(message);
    }
}
