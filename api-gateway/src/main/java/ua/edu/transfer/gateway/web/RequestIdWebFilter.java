package ua.edu.transfer.gateway.web;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.security.Principal;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Request correlation id. The gateway accepts the client's X-Request-Id if it looks like an id, otherwise generates one;
 * returns it to the client and passes it to the service (which writes it into every log line). The WebFilter runs
 * first, so the id is present even on 401/429/503 answers that never reach a service. The service request is completed by
 * {@link Propagation} (a GlobalFilter): the request cannot be changed in the WebFilter because later gateway filters
 * mutate its headers. Access log line: id, method, path, status, duration, user.
 */
@Component
public class RequestIdWebFilter implements WebFilter, Ordered {

    public static final String HEADER = "X-Request-Id";
    static final String ID_ATTRIBUTE = RequestIdWebFilter.class.getName() + ".id";
    static final String USER_ATTRIBUTE = RequestIdWebFilter.class.getName() + ".user";
    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9._-]{8,64}");
    private static final Logger access = LoggerFactory.getLogger("gateway.access");

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String incoming = exchange.getRequest().getHeaders().getFirst(HEADER);
        String requestId = incoming != null && VALID.matcher(incoming).matches() ? incoming : UUID.randomUUID().toString();
        exchange.getAttributes().put(ID_ATTRIBUTE, requestId);
        exchange.getResponse().getHeaders().set(HEADER, requestId);

        long start = System.nanoTime();
        return chain.filter(exchange).doFinally(signal -> access.info("{} {} {} -> {} {}ms user={}",
                requestId, exchange.getRequest().getMethod(), exchange.getRequest().getPath().value(),
                exchange.getResponse().getStatusCode(), (System.nanoTime() - start) / 1_000_000,
                exchange.getAttributeOrDefault(USER_ATTRIBUTE, "-")));
    }

    /** After the security filters, remembers the user name (sub) for the access log. */
    @Component
    static class PrincipalCapture implements WebFilter, Ordered {

        @Override
        public int getOrder() {
            return Ordered.LOWEST_PRECEDENCE;
        }

        @Override
        public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
            return exchange.getPrincipal()
                    .map(Principal::getName)
                    .doOnNext(name -> exchange.getAttributes().put(USER_ATTRIBUTE, name))
                    .then(chain.filter(exchange));
        }
    }

    /**
     * Adds X-Request-Id to the service request (replacing any value from the client). The incoming headers may be read-only,
     * so the request is wrapped with its own copy of the headers, which later route filters (RemoveRequestHeader,
     * TokenRelay) may change too.
     */
    @Component
    static class Propagation implements GlobalFilter, Ordered {

        @Override
        public int getOrder() {
            return Ordered.HIGHEST_PRECEDENCE;
        }

        @Override
        public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
            String requestId = exchange.getAttribute(ID_ATTRIBUTE);
            HttpHeaders headers = new HttpHeaders();
            headers.addAll(exchange.getRequest().getHeaders());
            if (requestId != null) {
                headers.set(HEADER, requestId);
            }
            ServerHttpRequest request = new ServerHttpRequestDecorator(exchange.getRequest()) {
                @Override
                public HttpHeaders getHeaders() {
                    return headers;
                }
            };
            return chain.filter(exchange.mutate().request(request).build());
        }
    }
}
