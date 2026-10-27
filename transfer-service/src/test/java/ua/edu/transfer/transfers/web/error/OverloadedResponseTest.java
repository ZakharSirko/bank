package ua.edu.transfer.transfers.web.error;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import ua.edu.transfer.common.web.error.ApiExceptionHandler;
import ua.edu.transfer.transfers.exception.SagaOverloadedException;

import static org.assertj.core.api.Assertions.assertThat;

/** The saga admission-control exception is answered by the shared handler as 429 with Retry-After. */
class OverloadedResponseTest {

    @Test
    void overloaded_is429ProblemWithRetryAfter() {
        ResponseEntity<ProblemDetail> response = new ApiExceptionHandler()
                .handleOverloaded(new SagaOverloadedException("Too many transfers in progress (500), retry later"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
        assertThat(response.getBody().getTitle()).isEqualTo("Too many requests");
        assertThat(response.getBody().getDetail()).contains("retry later");
    }
}
