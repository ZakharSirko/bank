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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import ua.edu.transfer.account.domain.Account;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;

/**
 * Account cache (cache-aside, key = account id, value = the Account entity as JSON).
 * <ul>
 *   <li>TTL from spring.cache.redis.time-to-live.</li>
 *   <li>The key prefix carries a format version ("account-service:v2:accounts::id"): after an entity change the new
 *       version does not read old entries, which expire with their TTL.</li>
 *   <li>Unknown JSON fields are ignored, so versions in a rolling deployment can read each other's entries.</li>
 *   <li>TransactionAwareCacheManagerProxy: put/evict only run after the transaction commits.</li>
 *   <li>An unavailable Redis does not fail requests ({@link ResilientCacheManager}): a miss and a log line, data from PostgreSQL.</li>
 * </ul>
 * The cache does not bypass authorisation: the owner check (AccountAccess) runs on the account that was read.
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
        // fields, not getters: getAvailableBalance() is derived and must not be cached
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
        return new AccountCacheManager(new ResilientCacheManager(redisCacheManager,
                ResilientCacheManager.breaker(slowCall, openStateWait), registry.getIfAvailable()), connectionFactory);
    }

    /** The transaction-aware cache manager, plus eviction of several keys with one Redis DEL. */
    public static final class AccountCacheManager extends TransactionAwareCacheManagerProxy {

        private final ResilientCacheManager resilient;
        private final RedisConnectionFactory connectionFactory;

        AccountCacheManager(ResilientCacheManager resilient, RedisConnectionFactory connectionFactory) {
            super(resilient);
            this.resilient = resilient;
            this.connectionFactory = connectionFactory;
        }

        /**
         * Evicts the keys at once (one DEL), right away: callers run it after the commit. The keys are the ones
         * RedisCache writes for this configuration (prefix + cache name + "::" + key as a string, UTF-8).
         */
        public void evictAll(String cacheName, Collection<?> keys) {
            if (keys.isEmpty()) {
                return;
            }
            byte[][] redisKeys = keys.stream().map(key -> (KEY_PREFIX + cacheName + "::" + key)
                    .getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
            resilient.evictAll(cacheName, keys, () -> {
                try (RedisConnection connection = connectionFactory.getConnection()) {
                    connection.keyCommands().del(redisKeys);
                }
            });
        }
    }
}
