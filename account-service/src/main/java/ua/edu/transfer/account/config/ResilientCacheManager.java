package ua.edu.transfer.account.config;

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
 * Кеш - оптимізація, а не джерело істини: збій Redis не має перетворюватись на помилку запиту.
 * Читання при збої = промах (дані беруться з БД), запис і видалення при збої лише логуються.
 * <p>
 * Чому не тільки CacheErrorHandler: він охоплює виклики з анотацій, але TransactionAwareCacheManagerProxy
 * відкладає put/evict до afterCommit, і там виняток Redis вилетів би вже після коміту, повз обробник.
 * Ця обгортка стоїть під транзакційним декоратором, тож захищає і відкладені операції.
 * <p>
 * <b>Circuit breaker.</b> Коли Redis не відмовляє одразу, а "висить", кожна операція чекає таймаут
 * (spring.data.redis.timeout) і запит до API сповільнюється на секунди. Після серії збоїв breaker
 * відкривається: get/put одразу йдуть повз Redis (промах), без очікування; через waitDurationInOpenState
 * кілька пробних викликів перевіряють, чи Redis повернувся. evict/clear виконуються завжди (лише
 * фіксуючи результат у breaker): пропущене видалення залишило б у кеші застарілий баланс до кінця TTL.
 */
public class ResilientCacheManager implements CacheManager {

    private static final Logger log = LoggerFactory.getLogger(ResilientCacheManager.class);

    private final CacheManager delegate;
    private final CircuitBreaker breaker;
    private final MeterRegistry registry; // null - без метрик (unit-тести)
    private final ConcurrentMap<String, Cache> caches = new ConcurrentHashMap<>();

    public ResilientCacheManager(CacheManager delegate) {
        this(delegate, defaultBreaker());
    }

    ResilientCacheManager(CacheManager delegate, CircuitBreaker breaker) {
        this(delegate, breaker, null);
    }

    /**
     * Метрики: {@code bank.cache.requests{cache,result}} (hit / miss / error / skipped - breaker відкритий)
     * і стан breaker-а ({@code resilience4j_circuitbreaker_state{name="redis-cache"}}, як у gateway).
     */
    public ResilientCacheManager(CacheManager delegate, CircuitBreaker breaker, MeterRegistry registry) {
        this.delegate = delegate;
        this.breaker = breaker;
        this.registry = registry;
        if (registry != null) {
            new TaggedCircuitBreakerMetricsPublisher(registry).publishMetrics(breaker);
        }
        breaker.getEventPublisher().onStateTransition(e ->
                log.warn("Redis cache circuit breaker: {}", e.getStateTransition()));
    }

    static CircuitBreaker defaultBreaker() {
        return CircuitBreaker.of("redis-cache", CircuitBreakerConfig.custom()
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50)
                .slowCallDurationThreshold(Duration.ofMillis(500))
                .slowCallRateThreshold(80)
                .waitDurationInOpenState(Duration.ofSeconds(30))
                .permittedNumberOfCallsInHalfOpenState(2)
                .build());
    }

    CircuitBreaker breaker() {
        return breaker;
    }

    @Override
    public Cache getCache(String name) {
        return caches.computeIfAbsent(name, n -> {
            Cache target = delegate.getCache(n);
            return target == null ? null : new ResilientCache(target);
        });
    }

    @Override
    public Collection<String> getCacheNames() {
        return delegate.getCacheNames();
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
            } catch (Exception e) {
                throw new ValueRetrievalException(key, valueLoader, e);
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
                target.evict(key); // запис застаріє сам за TTL, якщо видалити не вдалося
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

        /** @param always виконати навіть при відкритому breaker (видалення важливіше за швидкість) */
        private <T> T guarded(String operation, Object key, Supplier<T> call, T fallback, boolean always) {
            boolean permitted = breaker.tryAcquirePermission();
            if (!permitted && !always) {
                if ("get".equals(operation)) {
                    count("skipped");
                }
                return fallback; // breaker відкритий: не чекаємо на Redis
            }
            long start = System.nanoTime();
            try {
                T result = call.get();
                if (permitted) {
                    breaker.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                }
                return result;
            } catch (RuntimeException e) {
                if (permitted) {
                    breaker.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, e);
                }
                if ("get".equals(operation)) {
                    count("error");
                }
                log.warn("Cache '{}' {} failed for key {}, falling back to the database: {}",
                        target.getName(), operation, key, e.toString());
                return fallback;
            }
        }
    }
}
