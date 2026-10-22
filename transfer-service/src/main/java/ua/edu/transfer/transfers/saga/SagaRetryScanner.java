package ua.edu.transfer.transfers.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "transfer.saga.scanner.enabled", havingValue = "true", matchIfMissing = true)
public class SagaRetryScanner {

    private static final Logger log = LoggerFactory.getLogger(SagaRetryScanner.class);

    private final TransferSagaService saga;

    public SagaRetryScanner(TransferSagaService saga) {
        this.saga = saga;
    }

    @Scheduled(fixedDelayString = "${transfer.saga.scan-interval-ms:1000}")
    public void run() {
        int processed = saga.retryDueTransfers();
        if (processed > 0) {
            log.debug("Saga scanner processed {} transfers", processed);
        }
    }
}
