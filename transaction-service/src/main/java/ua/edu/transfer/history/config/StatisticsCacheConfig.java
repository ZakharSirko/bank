package ua.edu.transfer.history.config;

import ua.edu.transfer.common.cache.ResilientCacheManager;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import ua.edu.transfer.history.dto.CategoryTotal;
import ua.edu.transfer.history.dto.CounterpartyTotal;
import ua.edu.transfer.history.dto.DailyTurnover;
import ua.edu.transfer.history.dto.StatementSummary;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static ua.edu.transfer.history.cache.StatisticsCacheKeys.*;

/**
 * Redis cache of statistics aggregations (cache-aside). Only aggregations ($group/$facet over a period) are cached: they
 * are the most expensive queries of the service and their result changes only with a new account event. Statements
 * (filtered pages) and lookups by id are not cached: cheap indexed queries with countless parameter combinations, so the
 * hit rate would be low.
 * <ul>
 *   <li>Invalidation by account versions (see StatisticsCacheKeys); the TTL bounds the life of orphaned entries.</li>
 *   <li>A typed serializer per cache: no class metadata in the JSON.</li>
 *   <li>A Redis failure is a miss (ResilientCacheManager): statistics are computed from MongoDB.</li>
 *   <li>One circuit breaker for all of this service's Redis use: the cache and the account-version reads
 *       (StatisticsCacheKeys). Otherwise, with a hanging Redis, the cache would already be bypassed while version reads
 *       still waited for the timeout on every request.</li>
 * </ul>
 * Disabled by app.cache.enabled=false (then @Cacheable has no effect).
 */
@Configuration
@EnableCaching
@ConditionalOnProperty(name = "app.cache.enabled", havingValue = "true", matchIfMissing = true)
public class StatisticsCacheConfig {

    static final String KEY_PREFIX = "transaction-service:v1:";

    @Bean
    CircuitBreaker redisCacheBreaker(@Value("${app.cache.breaker.slow-call-threshold:500ms}") Duration slowCall,
                                     @Value("${app.cache.breaker.open-state-wait:30s}") Duration openStateWait) {
        return ResilientCacheManager.breaker(slowCall, openStateWait);
    }

    @Bean
    CacheManager cacheManager(RedisConnectionFactory connectionFactory, CircuitBreaker redisCacheBreaker,
                              ObjectProvider<MeterRegistry> registry,
                              @Value("${app.cache.statistics.ttl:10m}") Duration ttl) {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        var types = mapper.getTypeFactory();

        Map<String, JavaType> caches = Map.of(
                DAILY, types.constructCollectionType(List.class, DailyTurnover.class),
                TOP_COUNTERPARTIES, types.constructCollectionType(List.class, CounterpartyTotal.class),
                BY_CATEGORY, types.constructCollectionType(List.class, CategoryTotal.class),
                SUMMARY, types.constructType(StatementSummary.class));

        RedisCacheConfiguration defaults = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(ttl)
                .disableCachingNullValues()
                .computePrefixWith(cacheName -> KEY_PREFIX + cacheName + "::")
                .serializeKeysWith(RedisSerializationContext.SerializationPair
                        .fromSerializer(new StringRedisSerializer()));

        RedisCacheManager.RedisCacheManagerBuilder builder = RedisCacheManager.builder(connectionFactory)
                .cacheDefaults(defaults)
                .disableCreateOnMissingCache();
        caches.forEach((name, type) -> builder.withCacheConfiguration(name, defaults.serializeValuesWith(
                RedisSerializationContext.SerializationPair.fromSerializer(
                        new Jackson2JsonRedisSerializer<>(mapper, type)))));
        RedisCacheManager redisCacheManager = builder.build();
        redisCacheManager.afterPropertiesSet(); // not a bean (ResilientCacheManager wraps it): create the caches ourselves
        return new ResilientCacheManager(redisCacheManager, redisCacheBreaker, registry.getIfAvailable());
    }
}
