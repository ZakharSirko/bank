package ua.edu.transfer.gateway.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;

/**
 * 429 від rate limiter у форматі RFC 7807, як і решта відповідей gateway (401/403, fallback 503/504).
 * RequestRateLimiter лише ставить статус і завершує відповідь без тіла, тож відповідь загортається:
 * якщо її завершують зі статусом 429 без тіла, замість порожнього тіла пишеться ProblemDetail і Retry-After.
 * Заголовки X-RateLimit-* фільтр ставить раніше, вони зберігаються.
 */
@Component
public class RateLimitProblemFilter implements WebFilter, Ordered {

    static final String RETRY_AFTER_SECONDS = "1"; // поповнення відра - щонайменше 1 запит/с

    private final ObjectMapper mapper;
    private final MeterRegistry registry;

    public RateLimitProblemFilter(ObjectMapper mapper, MeterRegistry registry) {
        this.mapper = mapper;
        this.registry = registry;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 1; // одразу після RequestIdWebFilter
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpResponseDecorator response = new ServerHttpResponseDecorator(exchange.getResponse()) {
            @Override
            public Mono<Void> setComplete() {
                if (!HttpStatus.TOO_MANY_REQUESTS.equals(getStatusCode()) || isCommitted()) {
                    return super.setComplete();
                }
                Route route = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
                // bank.gateway.rate.limited{route} - скільки запитів відхилив rate limiter і на якому маршруті
                registry.counter("bank.gateway.rate.limited", "route", route == null ? "unknown" : route.getId()).increment();
                ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS,
                        "Rate limit exceeded for this user. Retry after the time given in Retry-After.");
                pd.setTitle("Too Many Requests");
                pd.setInstance(URI.create(exchange.getRequest().getPath().value()));
                byte[] body;
                try {
                    body = mapper.writeValueAsBytes(pd);
                } catch (JsonProcessingException e) {
                    return super.setComplete();
                }
                getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
                getHeaders().set(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS);
                return writeWith(Mono.just(bufferFactory().wrap(body)));
            }
        };
        return chain.filter(exchange.mutate().response(response).build());
    }
}
