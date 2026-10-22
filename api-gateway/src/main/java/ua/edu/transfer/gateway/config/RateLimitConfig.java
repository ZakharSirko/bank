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
 * Rate limiting: алгоритм token bucket у Redis (RedisRateLimiter, атомарний Lua-скрипт), отже ліміт спільний
 * для всіх інстансів gateway. Ключ - користувач (sub токена або сесії), для анонімних - IP клієнта.
 * <p>
 * Два незалежні "відра": загальне для API і суворіше для створення переказів. RedisRateLimiter не додає
 * id маршруту до ключа Redis, тож відра розводяться префіксом у KeyResolver.
 * <p>
 * Redis недоступний -> fail-open: RedisRateLimiter пропускає запит і логує помилку. Ліміт тут захищає від
 * зловживань, а не є умовою коректності (подвійне списання неможливе завдяки Idempotency-Key і сазі),
 * тому відмова всім клієнтам через збій кешу була б гіршою за тимчасову відсутність ліміту.
 */
@Configuration
public class RateLimitConfig {

    @Bean
    @Primary
    RedisRateLimiter apiRateLimiter(GatewayProperties props) {
        GatewayProperties.Limit l = props.rateLimits().api();
        return new RedisRateLimiter(l.replenishRate(), l.burstCapacity());
    }

    @Bean
    RedisRateLimiter transferCreateRateLimiter(GatewayProperties props) {
        GatewayProperties.Limit l = props.rateLimits().transferCreate();
        return new RedisRateLimiter(l.replenishRate(), l.burstCapacity());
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

    /** Ім'я принципала = sub (і для Bearer, і для сесії BFF), тож обидва канали ділять один ліміт. */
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
