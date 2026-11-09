package ua.edu.transfer.gateway.config;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cloud.gateway.filter.factory.RetryGatewayFilterFactory;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.GatewayFilterSpec;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import ua.edu.transfer.gateway.web.RequestIdWebFilter;

import io.netty.channel.ConnectTimeoutException;

import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

/**
 * Routes: service API paths pass through unchanged (/api/v1/..., /api/v2/accounts/...), so account-service versioning
 * is kept and a client only changes the host.
 * <pre>
 *   /api/v1/transactions/**, /api/v1/accounts/{id}/transactions, /api/v1/accounts/{id}/statistics/** -> transaction-service
 *   POST /api/v1|v2|v3/transfers                                    -> transfer-service (stricter limit; v1 orchestration,
 *                                                                      v2 choreography, v3 risk-adaptive saga)
 *   /api/v1/transfers/**                                            -> transfer-service
 *   /api/v1/accounts/**, /api/v2/accounts/**                         -> account-service
 *   /api/v1/fraud/**                                                -> fraud-service (checks, blocklist)
 *   /docs/{service}/...                                             -> the service's /v3/api-docs (aggregated Swagger UI)
 * </pre>
 * History under /api/v1/accounts/{id}/... is matched before the general accounts route (order).
 * <p>
 * Filters of every API route, outermost first: circuit breaker with fallback -> retry (GET only) -> rate limit -> token
 * relay -> Cookie removal. Services echo the X-Request-Id the gateway already set on the response, so the duplicate is
 * dropped (RETAIN_FIRST).
 */
@Configuration
public class RoutesConfig {

    static final String ACCOUNT = "account-service";
    static final String TRANSFER = "transfer-service";
    static final String TRANSACTION = "transaction-service";
    static final String FRAUD = "fraud-service";

    @Bean
    RouteLocator apiRoutes(RouteLocatorBuilder routes, GatewayProperties props,
                           RedisRateLimiter apiRateLimiter, KeyResolver apiKeyResolver,
                           @Qualifier("transferCreateRateLimiter") RedisRateLimiter transferCreateRateLimiter,
                           @Qualifier("transferCreateKeyResolver") KeyResolver transferCreateKeyResolver) {
        URI account = props.services().account();
        URI transfer = props.services().transfer();
        URI transaction = props.services().transaction();
        URI fraud = props.services().fraud();

        return routes.routes()
                .route("history", route -> route.order(1)
                        .path("/api/v1/transactions", "/api/v1/transactions/**",
                                "/api/v1/accounts/*/transactions", "/api/v1/accounts/*/transactions/**",
                                "/api/v1/accounts/*/statistics/**")
                        .filters(filters -> api(filters, TRANSACTION, apiRateLimiter, apiKeyResolver))
                        .uri(transaction))
                .route("transfer-create", route -> route.order(2)
                        .method(HttpMethod.POST).and().path("/api/v1/transfers", "/api/v2/transfers", "/api/v3/transfers")
                        .filters(filters -> api(filters, TRANSFER, transferCreateRateLimiter, transferCreateKeyResolver))
                        .uri(transfer))
                .route("transfers", route -> route.order(3)
                        .path("/api/v1/transfers", "/api/v1/transfers/**", "/api/v2/transfers", "/api/v3/transfers")
                        .filters(filters -> api(filters, TRANSFER, apiRateLimiter, apiKeyResolver))
                        .uri(transfer))
                .route("accounts", route -> route.order(4)
                        .path("/api/v1/accounts", "/api/v1/accounts/**", "/api/v2/accounts", "/api/v2/accounts/**")
                        .filters(filters -> api(filters, ACCOUNT, apiRateLimiter, apiKeyResolver))
                        .uri(account))
                .route("fraud", route -> route.order(5)
                        .path("/api/v1/fraud/**")
                        .filters(filters -> api(filters, FRAUD, apiRateLimiter, apiKeyResolver))
                        .uri(fraud))
                // service OpenAPI documents for the gateway's Swagger UI (public, like /v3/api-docs in the services themselves)
                .route("docs-accounts-v1", route -> route.path("/docs/accounts/v1")
                        .filters(filters -> docs(filters, "/v3/api-docs/v1")).uri(account))
                .route("docs-accounts-v2", route -> route.path("/docs/accounts/v2")
                        .filters(filters -> docs(filters, "/v3/api-docs/v2")).uri(account))
                .route("docs-transfers", route -> route.path("/docs/transfers")
                        .filters(filters -> docs(filters, "/v3/api-docs")).uri(transfer))
                .route("docs-history", route -> route.path("/docs/history")
                        .filters(filters -> docs(filters, "/v3/api-docs")).uri(transaction))
                .route("docs-fraud", route -> route.path("/docs/fraud")
                        .filters(filters -> docs(filters, "/v3/api-docs")).uri(fraud))
                .build();
    }

    private static GatewayFilterSpec api(GatewayFilterSpec filters, String service,
                                         RedisRateLimiter limiter, KeyResolver keyResolver) {
        return filters
                // a failure, timeout or 502/503/504 of the service -> fallback with a ProblemDetail instead of a hanging client;
                // a 4xx/500 of the service is a real answer: it passes through unchanged and does not open the breaker.
                // account-service answers 503 only for an account whose database shard is down: a real answer for that
                // account, so it passes through and does not open the breaker for the accounts of the other shards
                .circuitBreaker(cb -> {
                    cb.setName(service).setFallbackUri("forward:/fallback/" + service).addStatusCode("502").addStatusCode("504");
                    if (!ACCOUNT.equals(service)) {
                        cb.addStatusCode("503");
                    }
                })
                // retry GET only: POST/PUT/PATCH/DELETE may already have run on the service
                .retry(retry -> retry.setRetries(2)
                        .setMethods(HttpMethod.GET)
                        .setSeries()
                        .setStatuses(HttpStatus.BAD_GATEWAY, HttpStatus.SERVICE_UNAVAILABLE)
                        .setExceptions(IOException.class, TimeoutException.class)
                        .setBackoff(new RetryGatewayFilterFactory.BackoffConfig(
                                Duration.ofMillis(100), Duration.ofMillis(500), 2, true)))
                // no connection (a stopped replica): the request never reached the service, so any method may be retried,
                // and with lb:// the retry goes to the next replica. Without it the failures of one dead replica open the
                // breaker for the whole service and the healthy replicas get no traffic for wait-duration-in-open-state
                .retry(retry -> retry.setRetries(2)
                        .setMethods(HttpMethod.values())
                        .setSeries()
                        .setStatuses()
                        .setExceptions(ConnectException.class, ConnectTimeoutException.class, NoRouteToHostException.class)
                        .setBackoff(new RetryGatewayFilterFactory.BackoffConfig(
                                Duration.ofMillis(20), Duration.ofMillis(200), 2, false)))
                .requestRateLimiter(rl -> rl.setRateLimiter(limiter).setKeyResolver(keyResolver))
                // BFF: the session's access token (refreshed as needed) -> Authorization: Bearer; Bearer requests stay as they are
                .tokenRelay()
                // the services do not need the gateway's session cookie or CSRF token: they work with JWTs only
                .removeRequestHeader("Cookie")
                .removeRequestHeader("X-XSRF-TOKEN")
                .dedupeResponseHeader(RequestIdWebFilter.HEADER, "RETAIN_FIRST");
    }

    private static GatewayFilterSpec docs(GatewayFilterSpec filters, String path) {
        return filters.setPath(path).removeRequestHeader("Cookie").removeRequestHeader("Authorization")
                .dedupeResponseHeader(RequestIdWebFilter.HEADER, "RETAIN_FIRST");
    }
}
