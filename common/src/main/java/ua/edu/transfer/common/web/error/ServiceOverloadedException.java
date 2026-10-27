package ua.edu.transfer.common.web.error;

/** Admission control refused new work: HTTP 429 with Retry-After, the same contract as the gateway rate limiter. */
public class ServiceOverloadedException extends RuntimeException {

    public ServiceOverloadedException(String message) {
        super(message);
    }
}
