package ua.edu.transfer.gateway.config;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.filter.ratelimit.RedisRateLimiter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.security.Principal;

/**
 * Rate limiting: token bucket in Redis (RedisRateLimiter, an atomic Lua script), so the limit is shared by all gateway
 * instances. Key: the user (token or session sub), the client IP for anonymous requests.
 * <p>
 * Two independent buckets: a general one for the API and a stricter one for creating transfers. RedisRateLimiter does not
 * put the route id into the Redis key, so the buckets are separated by a prefix in the KeyResolver.
 * <p>
 * Redis unavailable -> fail-open: RedisRateLimiter lets the request through and logs the error. The limit protects against
 * abuse, it is not a correctness condition (a double debit is impossible thanks to Idempotency-Key and the saga), so
 * refusing every client because of a cache failure would be worse than briefly having no limit.
 */
@Configuration
public class RateLimitConfig {

    @Bean
    @Primary
    RedisRateLimiter apiRateLimiter(GatewayProperties props) {
        GatewayProperties.Limit limit = props.rateLimits().api();
        return new RedisRateLimiter(limit.replenishRate(), limit.burstCapacity());
    }

    @Bean
    RedisRateLimiter transferCreateRateLimiter(GatewayProperties props) {
        GatewayProperties.Limit limit = props.rateLimits().transferCreate();
        return new RedisRateLimiter(limit.replenishRate(), limit.burstCapacity());
    }

    @Bean
    @Primary
    KeyResolver apiKeyResolver() {
        return exchange -> userOrIp(exchange).map(key -> "api:" + key);
    }

    @Bean
    KeyResolver transferCreateKeyResolver() {
        return exchange -> userOrIp(exchange).map(key -> "transfer-create:" + key);
    }

    /** The principal name is sub (for Bearer and BFF sessions alike), so both channels share one limit. */
    static Mono<String> userOrIp(ServerWebExchange exchange) {
        return exchange.getPrincipal()
                .map(Principal::getName)
                .map(name -> "user:" + name)
                .switchIfEmpty(Mono.fromSupplier(() -> "ip:" + clientIp(exchange)));
    }

    private static String clientIp(ServerWebExchange exchange) {
        InetSocketAddress remote = exchange.getRequest().getRemoteAddress();
        return remote == null || remote.getAddress() == null ? "unknown" : remote.getAddress().getHostAddress();
    }
}
