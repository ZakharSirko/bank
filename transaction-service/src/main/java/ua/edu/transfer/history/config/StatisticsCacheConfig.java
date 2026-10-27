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
 * Кеш агрегацій статистики в Redis (cache-aside). Кешуються лише агрегації ($group/$facet по періоду):
 * це найдорожчі запити сервісу, а їхній результат змінюється тільки з новою подією рахунку.
 * Виписки (сторінки з фільтрами) і пошук за id не кешуються: це дешеві індексні запити з безліччю
 * комбінацій параметрів, тож частка влучань була б мала.
 * <ul>
 *   <li>Інвалідація - версіями рахунку (див. StatisticsCacheKeys), TTL обмежує життя осиротілих записів.</li>
 *   <li>Окремий типізований серіалізатор на кожен кеш: без службових полів класу в JSON.</li>
 *   <li>Збій Redis = промах (ResilientCacheManager): статистика рахується з MongoDB.</li>
 *   <li>Один circuit breaker на весь Redis цього сервісу: і кеш, і читання версії рахунку (StatisticsCacheKeys).
 *       Інакше при «завислому» Redis кеш уже пропускався б, а читання версії й далі чекало б таймаут на кожен запит.</li>
 * </ul>
 * Вимикається app.cache.enabled=false (тоді @Cacheable не діє).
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
        redisCacheManager.afterPropertiesSet(); // не бін (його обгортає ResilientCacheManager): кеші створюємо самі
        return new ResilientCacheManager(redisCacheManager, redisCacheBreaker, registry.getIfAvailable());
    }
}
