package ua.edu.transfer.common.cache;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetricsPublisher;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;

import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The cache is an optimisation, not a source of truth: a Redis failure must not fail the request. A failed read is a
 * miss (the data comes from the database); failed writes and evictions are only logged.
 * <p>
 * Why not just a CacheErrorHandler: it covers annotation-driven calls, but TransactionAwareCacheManagerProxy defers
 * put/evict to afterCommit, where a Redis exception would escape after the commit. This wrapper sits under the
 * transactional decorator, so deferred operations are protected too.
 * <p>
 * <b>Circuit breaker.</b> When Redis hangs instead of failing fast, every operation waits for the client timeout and
 * API calls slow down by seconds. After a series of failures the breaker opens: get/put bypass Redis at once (a miss)
 * until a few probe calls show it is back. Evict/clear always run (only recording the outcome): a skipped eviction
 * would leave stale data, e.g. an old balance, in the cache until the TTL.
 */
public class ResilientCacheManager implements CacheManager {

    private static final Logger log = LoggerFactory.getLogger(ResilientCacheManager.class);

    private final CacheManager delegate;
    private final CircuitBreaker breaker;
    private final MeterRegistry registry; // null: no metrics (unit tests)
    private final ConcurrentMap<String, Cache> caches = new ConcurrentHashMap<>();

    public ResilientCacheManager(CacheManager delegate) {
        this(delegate, defaultBreaker());
    }

    ResilientCacheManager(CacheManager delegate, CircuitBreaker breaker) {
        this(delegate, breaker, null);
    }

    /**
     * Metrics: {@code bank.cache.requests{cache,result}} (hit / miss / error / skipped while the breaker is open) and
     * the breaker state ({@code resilience4j_circuitbreaker_state{name="redis-cache"}}, as in the gateway).
     */
    public ResilientCacheManager(CacheManager delegate, CircuitBreaker breaker, MeterRegistry registry) {
        this.delegate = delegate;
        this.breaker = breaker;
        this.registry = registry;
        if (registry != null) {
            new TaggedCircuitBreakerMetricsPublisher(registry).publishMetrics(breaker);
        }
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("Redis cache circuit breaker: {}", event.getStateTransition()));
    }

    /** The breaker with its defaults: 500 ms counts as a slow call, an open breaker probes Redis again after 30 s. */
    public static CircuitBreaker defaultBreaker() {
        return breaker(Duration.ofMillis(500), Duration.ofSeconds(30));
    }

    /**
     * @param slowCallThreshold a Redis call slower than this counts as failing (app.cache.breaker.slow-call-threshold)
     * @param openStateWait     how long an open breaker bypasses Redis before probing it (app.cache.breaker.open-state-wait)
     */
    public static CircuitBreaker breaker(Duration slowCallThreshold, Duration openStateWait) {
        return CircuitBreaker.of("redis-cache", CircuitBreakerConfig.custom()
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50)
                .slowCallDurationThreshold(slowCallThreshold)
                .slowCallRateThreshold(80)
                .waitDurationInOpenState(openStateWait)
                .permittedNumberOfCallsInHalfOpenState(2)
                .build());
    }

    CircuitBreaker breaker() {
        return breaker;
    }

    @Override
    public Cache getCache(String name) {
        return caches.computeIfAbsent(name, cacheName -> {
            Cache target = delegate.getCache(cacheName);
            return target == null ? null : new ResilientCache(target);
        });
    }

    @Override
    public Collection<String> getCacheNames() {
        return delegate.getCacheNames();
    }

    /**
     * Several keys of one cache evicted by one call to the store (e.g. one Redis DEL), under the rules of evict: it runs
     * even when the breaker is open, its outcome is recorded, a failure is only logged (the entries expire with their TTL).
     */
    public void evictAll(String cacheName, Collection<?> keys, Runnable bulkEvict) {
        boolean permitted = breaker.tryAcquirePermission();
        long start = System.nanoTime();
        try {
            bulkEvict.run();
            if (permitted) {
                breaker.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
        } catch (RuntimeException exception) {
            if (permitted) {
                breaker.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, exception);
            }
            log.warn("Cache '{}' evict failed for keys {}, falling back to the database: {}", cacheName, keys,
                    exception.toString());
        }
    }

    final class ResilientCache implements Cache {

        private final Cache target;

        ResilientCache(Cache target) {
            this.target = target;
        }

        @Override
        public String getName() {
            return target.getName();
        }

        @Override
        public Object getNativeCache() {
            return target.getNativeCache();
        }

        @Override
        public ValueWrapper get(Object key) {
            return guarded("get", key, () -> counted(target.get(key)), null, false);
        }

        @Override
        public <T> T get(Object key, Class<T> type) {
            return guarded("get", key, () -> counted(target.get(key, type)), null, false);
        }

        private <T> T counted(T value) {
            count(value != null ? "hit" : "miss");
            return value;
        }

        private void count(String result) {
            if (registry != null) {
                registry.counter("bank.cache.requests", "cache", target.getName(), "result", result).increment();
            }
        }

        @Override
        public <T> T get(Object key, Callable<T> valueLoader) {
            ValueWrapper cached = get(key);
            if (cached != null) {
                @SuppressWarnings("unchecked") T value = (T) cached.get();
                return value;
            }
            try {
                T value = valueLoader.call();
                put(key, value);
                return value;
            } catch (Exception exception) {
                throw new ValueRetrievalException(key, valueLoader, exception);
            }
        }

        @Override
        public void put(Object key, Object value) {
            guarded("put", key, () -> {
                target.put(key, value);
                return null;
            }, null, false);
        }

        @Override
        public void evict(Object key) {
            guarded("evict", key, () -> {
                target.evict(key); // if this fails the entry still expires with its TTL
                return null;
            }, null, true);
        }

        @Override
        public boolean evictIfPresent(Object key) {
            return guarded("evict", key, () -> target.evictIfPresent(key), false, true);
        }

        @Override
        public void clear() {
            guarded("clear", "*", () -> {
                target.clear();
                return null;
            }, null, true);
        }

        /** @param always run even when the breaker is open (an eviction matters more than latency) */
        private <T> T guarded(String operation, Object key, Supplier<T> call, T fallback, boolean always) {
            boolean permitted = breaker.tryAcquirePermission();
            if (!permitted && !always) {
                if ("get".equals(operation)) {
                    count("skipped");
                }
                return fallback; // breaker open: do not wait for Redis
            }
            long start = System.nanoTime();
            try {
                T result = call.get();
                if (permitted) {
                    breaker.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                }
                return result;
            } catch (RuntimeException exception) {
                if (permitted) {
                    breaker.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, exception);
                }
                if ("get".equals(operation)) {
                    count("error");
                }
                log.warn("Cache '{}' {} failed for key {}, falling back to the database: {}",
                        target.getName(), operation, key, exception.toString());
                return fallback;
            }
        }
    }
}
