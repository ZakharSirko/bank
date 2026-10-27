package ua.edu.transfer.account.config;

import ua.edu.transfer.common.cache.ResilientCacheManager;
import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.transaction.TransactionAwareCacheManagerProxy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import ua.edu.transfer.account.domain.Account;

import java.time.Duration;

/**
 * Кеш рахунків (cache-aside, ключ = id рахунку, значення = сутність Account у JSON).
 * <ul>
 *   <li>TTL з spring.cache.redis.time-to-live (раніше значення з properties ігнорувалось: діяв жорсткий 5 хв).</li>
 *   <li>Префікс ключа з версією формату ("account-service:v2:accounts::id"): після зміни полів сутності
 *       нова версія не читає старі записи, а ті самі зникають за TTL.</li>
 *   <li>Невідомі поля в JSON ігноруються: під час поетапного розгортання різні версії сервісу читають кеш одна одної.</li>
 *   <li>TransactionAwareCacheManagerProxy: put/evict виконуються лише після коміту транзакції.</li>
 *   <li>Недоступний Redis не валить запити ({@link ResilientCacheManager}): промах + лог, дані з PostgreSQL.</li>
 * </ul>
 * Авторизацію кеш не обходить: перевірка власника (AccountAccess) виконується над прочитаним рахунком.
 */
@Configuration
@EnableCaching
public class RedisCacheConfig {

    static final String KEY_PREFIX = "account-service:v2:";

    @Bean
    public CacheManager cacheManager(RedisConnectionFactory connectionFactory, ObjectProvider<MeterRegistry> registry,
                                     @Value("${spring.cache.redis.time-to-live:5m}") Duration ttl,
                                     @Value("${app.cache.breaker.slow-call-threshold:500ms}") Duration slowCall,
                                     @Value("${app.cache.breaker.open-state-wait:30s}") Duration openStateWait) {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        // поля, а не геттери: getAvailableBalance() - похідне значення, його в кеші бути не повинно
        mapper.setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE);
        mapper.setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);

        RedisCacheConfiguration config = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(ttl)
                .disableCachingNullValues()
                .computePrefixWith(cacheName -> KEY_PREFIX + cacheName + "::")
                .serializeKeysWith(RedisSerializationContext.SerializationPair
                        .fromSerializer(new StringRedisSerializer()))
                .serializeValuesWith(RedisSerializationContext.SerializationPair
                        .fromSerializer(new Jackson2JsonRedisSerializer<>(mapper, Account.class)));

        RedisCacheManager redisCacheManager = RedisCacheManager.builder(connectionFactory)
                .cacheDefaults(config)
                .build();
        return new TransactionAwareCacheManagerProxy(new ResilientCacheManager(redisCacheManager,
                ResilientCacheManager.breaker(slowCall, openStateWait), registry.getIfAvailable()));
    }
}
