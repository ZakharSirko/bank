package ua.edu.transfer.history.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.cache.concurrent.ConcurrentMapCache;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Circuit breaker кешу без Spring і Redis: "Redis", що зависає на 100 мс і падає. Поки breaker закритий,
 * кожна операція чекає; після відкриття get/put не звертаються до Redis взагалі, evict - звертається.
 */
class ResilientCacheManagerTest {

    /** Кеш, що вдає зависання Redis: кожна операція чекає delayMs і (якщо failing) кидає виняток. */
    static final class FlakyCache extends ConcurrentMapCache {
        final AtomicInteger calls = new AtomicInteger();
        volatile boolean failing = true;
        final long delayMs;

        FlakyCache(long delayMs) {
            super("stats-summary");
            this.delayMs = delayMs;
        }

        private void hit() {
            calls.incrementAndGet();
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (failing) {
                throw new IllegalStateException("Redis command timed out");
            }
        }

        @Override
        public ValueWrapper get(Object key) {
            hit();
            return super.get(key);
        }

        @Override
        public void put(Object key, Object value) {
            hit();
            super.put(key, value);
        }

        @Override
        public void evict(Object key) {
            hit();
            super.evict(key);
        }
    }

    static CacheManager managerOf(Cache cache) {
        return new CacheManager() {
            @Override
            public Cache getCache(String name) {
                return cache;
            }

            @Override
            public Collection<String> getCacheNames() {
                return List.of(cache.getName());
            }
        };
    }

    static CircuitBreaker breaker(Duration openFor) {
        return CircuitBreaker.of("test", CircuitBreakerConfig.custom()
                .slidingWindowSize(5).minimumNumberOfCalls(5).failureRateThreshold(50)
                .waitDurationInOpenState(openFor).permittedNumberOfCallsInHalfOpenState(1).build());
    }

    @Test
    void afterRepeatedFailures_readsAndWritesSkipRedis_withoutWaiting() {
        FlakyCache redis = new FlakyCache(100);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMinutes(1)));
        Cache cache = manager.getCache("stats-summary");

        for (int i = 0; i < 5; i++) {
            assertThat(cache.get("k" + i)).isNull(); // помилка Redis = промах, без винятку
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int callsWhenOpened = redis.calls.get();

        long start = System.nanoTime();
        for (int i = 0; i < 50; i++) {
            assertThat(cache.get("k" + i)).isNull();
            cache.put("k" + i, "v");
        }
        long millis = (System.nanoTime() - start) / 1_000_000;

        assertThat(redis.calls.get()).as("open breaker short-circuits get/put").isEqualTo(callsWhenOpened);
        assertThat(millis).as("100 operations without waiting for Redis timeouts").isLessThan(1_000);
    }

    @Test
    void evict_isAlwaysAttempted_evenWhenBreakerIsOpen() {
        FlakyCache redis = new FlakyCache(0);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMinutes(1)));
        Cache cache = manager.getCache("stats-summary");
        for (int i = 0; i < 5; i++) {
            cache.get("k");
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int before = redis.calls.get();

        cache.evict("account-1");

        assertThat(redis.calls.get()).as("stale statistics must not survive in cache").isEqualTo(before + 1);
    }

    @Test
    void breakerCloses_whenRedisRecovers() throws InterruptedException {
        FlakyCache redis = new FlakyCache(0);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMillis(200)));
        Cache cache = manager.getCache("stats-summary");
        for (int i = 0; i < 5; i++) {
            cache.get("k");
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);

        redis.failing = false;
        Thread.sleep(300);
        cache.put("k", "v");                       // пробний виклик у HALF_OPEN

        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.CLOSED);
        assertThat(cache.get("k").get()).isEqualTo("v");
    }

    @Test
    void metrics_countHitsMissesAndSkips_andExposeBreakerState() {
        io.micrometer.core.instrument.simple.SimpleMeterRegistry meters = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        FlakyCache redis = new FlakyCache(0);
        redis.failing = false;
        CircuitBreaker breaker = breaker(Duration.ofMinutes(1));
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker, meters);
        Cache cache = manager.getCache("stats-summary");

        cache.get("k");          // промах
        cache.put("k", "v");
        cache.get("k");          // влучання
        breaker.transitionToOpenState();
        cache.get("k");          // breaker відкритий: Redis пропущено

        assertThat(meters.counter("bank.cache.requests", "cache", "stats-summary", "result", "miss").count()).isEqualTo(1);
        assertThat(meters.counter("bank.cache.requests", "cache", "stats-summary", "result", "hit").count()).isEqualTo(1);
        assertThat(meters.counter("bank.cache.requests", "cache", "stats-summary", "result", "skipped").count()).isEqualTo(1);
        assertThat(meters.get("resilience4j.circuitbreaker.state").tag("state", "open").gauge().value()).isEqualTo(1);
    }
}
