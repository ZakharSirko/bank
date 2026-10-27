package ua.edu.transfer.gateway.web;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;

import java.net.URI;
import java.util.concurrent.TimeoutException;

/**
 * The gateway's answer when the circuit breaker refused a request or the service did not reply. The client gets a clear
 * RFC 7807 error at once instead of hanging until the TCP timeout.
 * <ul>
 *   <li>504: the service did not answer in time, the operation MAY have run. For POST /transfers a retry with the same
 *       Idempotency-Key is safe (it returns the transfer already created).</li>
 *   <li>503 + Retry-After: the service is unavailable or the breaker is open (the request was never sent).</li>
 * </ul>
 */
@RestController
public class FallbackController {

    private static final Logger log = LoggerFactory.getLogger(FallbackController.class);
    static final String RETRY_AFTER_SECONDS = "15";

    @RequestMapping("/fallback/{service}")
    public ResponseEntity<ProblemDetail> fallback(@PathVariable String service, ServerWebExchange exchange) {
        Throwable cause = exchange.getAttribute(ServerWebExchangeUtils.CIRCUITBREAKER_EXECUTION_EXCEPTION_ATTR);
        URI original = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ORIGINAL_REQUEST_URL_ATTR) instanceof java.util.Set<?> urls
                && !urls.isEmpty() && urls.iterator().next() instanceof URI uri ? uri : null;

        HttpStatus status;
        String detail;
        if (cause instanceof TimeoutException) {
            status = HttpStatus.GATEWAY_TIMEOUT;
            detail = service + " did not respond in time. The operation may have been applied; "
                    + "repeat it with the same Idempotency-Key or check its status.";
        } else if (cause instanceof CallNotPermittedException) {
            status = HttpStatus.SERVICE_UNAVAILABLE;
            detail = service + " is temporarily unavailable (circuit breaker is open). Retry later.";
        } else {
            status = HttpStatus.SERVICE_UNAVAILABLE;
            detail = service + " is unavailable. Retry later.";
        }
        log.warn("Fallback for {} {} -> {} ({})", service, original != null ? original.getPath() : "?",
                status.value(), cause == null ? "no cause" : cause.toString());

        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setTitle(status == HttpStatus.GATEWAY_TIMEOUT ? "Gateway Timeout" : "Service Unavailable");
        pd.setProperty("service", service);
        if (original != null) {
            pd.setInstance(URI.create(original.getPath()));
        }
        ResponseEntity.BodyBuilder response = ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON);
        if (status == HttpStatus.SERVICE_UNAVAILABLE) {
            response.header(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS);
        }
        return response.body(pd);
    }
}
