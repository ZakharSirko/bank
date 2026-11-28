package ua.edu.transfer.account.web;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ua.edu.transfer.account.sharding.ShardUnavailableException;

/**
 * 503 for a request whose account lives in a shard that is down: the other shards' accounts keep working, so the
 * gateway does not count it against account-service as a whole.
 */
@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE)
public class ShardUnavailableHandler {

    @ExceptionHandler(ShardUnavailableException.class)
    public ResponseEntity<ProblemDetail> handle(ShardUnavailableException exception) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "The database shard of this account is temporarily unavailable, retry later");
        problem.setTitle("Shard unavailable");
        problem.setProperty("shard", exception.shard());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).header(HttpHeaders.RETRY_AFTER, "5").body(problem);
    }
}
