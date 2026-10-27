package ua.edu.transfer.history.cache;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Statistics cache keys with an account version ("generational keys").
 * <p>
 * Key = accountId + version + query parameters. A new event of the account increments its version (Redis INCR), so all
 * cached aggregations of that account stop being read at once: no key scans or deletes, old entries expire with the TTL.
 * Other accounts are untouched.
 * <p>
 * Why stale data never lands under a new version: the version is read BEFORE the aggregation is computed and incremented
 * AFTER the MongoDB write. A request that sees the new version started after the write and sees it; a request with the
 * old version can only store its result under the old key, which nobody reads any more.
 * <p>
 * Redis calls go through the cache's circuit breaker (bean redisCacheBreaker): while it is open the version is not read
 * (a unique key = a miss without waiting for a timeout), but the increment always runs, like an evict in the cache: a
 * skipped invalidation would leave stale statistics until the TTL.
 */
@Component("statisticsCacheKeys")
public class StatisticsCacheKeys {

    public static final String DAILY = "stats-daily";
    public static final String TOP_COUNTERPARTIES = "stats-top-counterparties";
    public static final String BY_CATEGORY = "stats-by-category";
    public static final String SUMMARY = "stats-summary";

    static final String VERSION_KEY_PREFIX = "transaction-service:stats-version:";

    private static final Logger log = LoggerFactory.getLogger(StatisticsCacheKeys.class);

    private final ObjectProvider<StringRedisTemplate> redis;
    private final ObjectProvider<CircuitBreaker> breaker;
    private final boolean enabled;

    public StatisticsCacheKeys(ObjectProvider<StringRedisTemplate> redis, ObjectProvider<CircuitBreaker> breaker,
                               @Value("${app.cache.enabled:true}") boolean enabled) {
        this.redis = redis;
        this.breaker = breaker;
        this.enabled = enabled;
    }

    /** Used from @Cacheable(key = "@statisticsCacheKeys.key(...)"). */
    public String key(UUID accountId, Object... params) {
        return accountId + ":v" + version(accountId) + ":"
                + Arrays.stream(params).map(String::valueOf).collect(Collectors.joining(":"));
    }

    /** Called after a new operation of the account is written. */
    public void invalidate(UUID accountId) {
        if (!enabled) {
            return;
        }
        CircuitBreaker cb = breaker.getIfAvailable();
        boolean permitted = cb == null || cb.tryAcquirePermission();
        long start = System.nanoTime();
        try {
            redis.getObject().opsForValue().increment(VERSION_KEY_PREFIX + accountId);
            if (cb != null && permitted) {
                cb.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException exception) {
            if (cb != null && permitted) {
                cb.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, exception);
            }
            // Redis unavailable: old aggregations may be served until the TTL.
            log.warn("Statistics cache of account {} not invalidated, may be stale up to TTL: {}", accountId, exception.toString());
        }
    }

    private String version(UUID accountId) {
        CircuitBreaker cb = breaker.getIfAvailable();
        if (cb != null && !cb.tryAcquirePermission()) {
            return unknownVersion(); // breaker open: do not wait for Redis
        }
        long start = System.nanoTime();
        try {
            String version = redis.getObject().opsForValue().get(VERSION_KEY_PREFIX + accountId);
            if (cb != null) {
                cb.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            return version == null ? "0" : version;
        } catch (RuntimeException exception) {
            if (cb != null) {
                cb.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, exception);
            }
            return unknownVersion();
        }
    }

    /** Unknown version: a unique key guarantees no stale entry is read. */
    private static String unknownVersion() {
        return "x" + UUID.randomUUID();
    }
}
