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

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

/**
 * Маршрути: шляхи API сервісів проходять без змін (/api/v1/..., /api/v2/accounts/...), тож версіонування
 * account-service зберігається, а клієнт змінює лише хост.
 * <pre>
 *   /api/v1/transactions/**, /api/v1/accounts/{id}/transactions, /api/v1/accounts/{id}/statistics/** -> transaction-service
 *   POST /api/v1|v2|v3/transfers                                    -> transfer-service (суворіший ліміт; v1 оркестрація,
 *                                                                      v2 хореографія, v3 ризик-адаптивна сага)
 *   /api/v1/transfers/**                                            -> transfer-service
 *   /api/v1/accounts/**, /api/v2/accounts/**                         -> account-service
 *   /api/v1/fraud/**                                                -> fraud-service (перевірки, чорний список)
 *   /docs/{service}/...                                             -> /v3/api-docs сервісу (агрегований Swagger UI)
 * </pre>
 * Історія під /api/v1/accounts/{id}/... перевіряється раніше за загальний маршрут рахунків (order).
 * <p>
 * Фільтри кожного API-маршруту (від зовнішнього до внутрішнього):
 * circuit breaker з fallback -> retry (лише GET) -> rate limit -> token relay -> зняття Cookie.
 * Сервіси повертають X-Request-Id, який gateway уже поставив у відповідь, тож дублікат прибирається (RETAIN_FIRST).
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
                .route("history", r -> r.order(1)
                        .path("/api/v1/transactions", "/api/v1/transactions/**",
                                "/api/v1/accounts/*/transactions", "/api/v1/accounts/*/transactions/**",
                                "/api/v1/accounts/*/statistics/**")
                        .filters(f -> api(f, TRANSACTION, apiRateLimiter, apiKeyResolver))
                        .uri(transaction))
                .route("transfer-create", r -> r.order(2)
                        .method(HttpMethod.POST).and().path("/api/v1/transfers", "/api/v2/transfers", "/api/v3/transfers")
                        .filters(f -> api(f, TRANSFER, transferCreateRateLimiter, transferCreateKeyResolver))
                        .uri(transfer))
                .route("transfers", r -> r.order(3)
                        .path("/api/v1/transfers", "/api/v1/transfers/**", "/api/v2/transfers", "/api/v3/transfers")
                        .filters(f -> api(f, TRANSFER, apiRateLimiter, apiKeyResolver))
                        .uri(transfer))
                .route("accounts", r -> r.order(4)
                        .path("/api/v1/accounts", "/api/v1/accounts/**", "/api/v2/accounts", "/api/v2/accounts/**")
                        .filters(f -> api(f, ACCOUNT, apiRateLimiter, apiKeyResolver))
                        .uri(account))
                .route("fraud", r -> r.order(5)
                        .path("/api/v1/fraud/**")
                        .filters(f -> api(f, FRAUD, apiRateLimiter, apiKeyResolver))
                        .uri(fraud))
                // OpenAPI-описи сервісів для Swagger UI gateway (публічні, як і /v3/api-docs у самих сервісах)
                .route("docs-accounts-v1", r -> r.path("/docs/accounts/v1")
                        .filters(f -> docs(f, "/v3/api-docs/v1")).uri(account))
                .route("docs-accounts-v2", r -> r.path("/docs/accounts/v2")
                        .filters(f -> docs(f, "/v3/api-docs/v2")).uri(account))
                .route("docs-transfers", r -> r.path("/docs/transfers")
                        .filters(f -> docs(f, "/v3/api-docs")).uri(transfer))
                .route("docs-history", r -> r.path("/docs/history")
                        .filters(f -> docs(f, "/v3/api-docs")).uri(transaction))
                .route("docs-fraud", r -> r.path("/docs/fraud")
                        .filters(f -> docs(f, "/v3/api-docs")).uri(fraud))
                .build();
    }

    private static GatewayFilterSpec api(GatewayFilterSpec f, String service,
                                         RedisRateLimiter limiter, KeyResolver keyResolver) {
        return f
                // Збій, таймаут або 502/503/504 сервісу -> fallback з ProblemDetail замість зависання клієнта.
                // 4xx/500 сервісу - це відповідь по суті, вона проходить без змін і не відкриває breaker.
                .circuitBreaker(cb -> cb.setName(service)
                        .setFallbackUri("forward:/fallback/" + service)
                        .addStatusCode("502").addStatusCode("503").addStatusCode("504"))
                // Повтор лише для GET: POST/PUT/PATCH/DELETE могли вже виконатися на сервісі.
                .retry(retry -> retry.setRetries(2)
                        .setMethods(HttpMethod.GET)
                        .setSeries()
                        .setStatuses(HttpStatus.BAD_GATEWAY, HttpStatus.SERVICE_UNAVAILABLE)
                        .setExceptions(IOException.class, TimeoutException.class)
                        .setBackoff(new RetryGatewayFilterFactory.BackoffConfig(
                                Duration.ofMillis(100), Duration.ofMillis(500), 2, true)))
                .requestRateLimiter(rl -> rl.setRateLimiter(limiter).setKeyResolver(keyResolver))
                // BFF: access token із сесії (з автооновленням) -> Authorization: Bearer; Bearer-запити не змінює
                .tokenRelay()
                // Сесійна cookie і CSRF-токен gateway сервісам не потрібні: вони працюють лише з JWT
                .removeRequestHeader("Cookie")
                .removeRequestHeader("X-XSRF-TOKEN")
                .dedupeResponseHeader(RequestIdWebFilter.HEADER, "RETAIN_FIRST");
    }

    private static GatewayFilterSpec docs(GatewayFilterSpec f, String path) {
        return f.setPath(path).removeRequestHeader("Cookie").removeRequestHeader("Authorization")
                .dedupeResponseHeader(RequestIdWebFilter.HEADER, "RETAIN_FIRST");
    }
}
