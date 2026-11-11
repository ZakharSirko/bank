package ua.edu.transfer.common.cache;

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
 * The cache circuit breaker without Spring or Redis: a "Redis" that hangs for 100 ms and then fails. While the breaker
 * is closed every operation waits; once it is open get/put no longer touch Redis, evict still does.
 */
class ResilientCacheManagerTest {

    /** A cache that imitates a hanging Redis: each operation waits delayMs and, while failing, throws. */
    static final class FlakyCache extends ConcurrentMapCache {
        final AtomicInteger calls = new AtomicInteger();
        volatile boolean failing = true;
        final long delayMs;

        FlakyCache(long delayMs) {
            super("accounts");
            this.delayMs = delayMs;
        }

        private void hit() {
            calls.incrementAndGet();
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException exception) {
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
        Cache cache = manager.getCache("accounts");

        for (int attempt = 0; attempt < 5; attempt++) {
            assertThat(cache.get("k" + attempt)).isNull(); // a Redis error is a miss, not an exception
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int callsWhenOpened = redis.calls.get();

        long start = System.nanoTime();
        for (int attempt = 0; attempt < 50; attempt++) {
            assertThat(cache.get("k" + attempt)).isNull();
            cache.put("k" + attempt, "v");
        }
        long millis = (System.nanoTime() - start) / 1_000_000;

        assertThat(redis.calls.get()).as("open breaker short-circuits get/put").isEqualTo(callsWhenOpened);
        assertThat(millis).as("100 operations without waiting for Redis timeouts").isLessThan(1_000);
    }

    @Test
    void evict_isAlwaysAttempted_evenWhenBreakerIsOpen() {
        FlakyCache redis = new FlakyCache(0);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMinutes(1)));
        Cache cache = manager.getCache("accounts");
        for (int attempt = 0; attempt < 5; attempt++) {
            cache.get("k");
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int before = redis.calls.get();

        cache.evict("account-1");

        assertThat(redis.calls.get()).as("stale balance must not survive in cache").isEqualTo(before + 1);
    }

    /** evictAll (one bulk call) follows evict's rules: attempted with the breaker open, a failure is logged, not thrown. */
    @Test
    void evictAll_isAlwaysAttempted_andAFailureDoesNotEscape() {
        FlakyCache redis = new FlakyCache(0);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMinutes(1)));
        Cache cache = manager.getCache("accounts");
        for (int attempt = 0; attempt < 5; attempt++) {
            cache.get("k");
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);
        AtomicInteger bulkCalls = new AtomicInteger();

        manager.evictAll("accounts", List.of("a", "b"), () -> {
            bulkCalls.incrementAndGet();
            throw new IllegalStateException("Redis command timed out");
        });

        assertThat(bulkCalls).as("attempted although the breaker is open").hasValue(1);
    }

    @Test
    void evictAll_successAndFailure_areRecordedInTheBreaker() {
        CircuitBreaker breaker = breaker(Duration.ofMinutes(1));
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(new FlakyCache(0)), breaker);

        manager.evictAll("accounts", List.of("a"), () -> { });
        manager.evictAll("accounts", List.of("a"), () -> {
            throw new IllegalStateException("down");
        });

        assertThat(breaker.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(1);
        assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
    }

    @Test
    void breakerCloses_whenRedisRecovers() throws InterruptedException {
        FlakyCache redis = new FlakyCache(0);
        ResilientCacheManager manager = new ResilientCacheManager(managerOf(redis), breaker(Duration.ofMillis(200)));
        Cache cache = manager.getCache("accounts");
        for (int attempt = 0; attempt < 5; attempt++) {
            cache.get("k");
        }
        assertThat(manager.breaker().getState()).isEqualTo(CircuitBreaker.State.OPEN);

        redis.failing = false;
        Thread.sleep(300);
        cache.put("k", "v");                       // probe call in HALF_OPEN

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
        Cache cache = manager.getCache("accounts");

        cache.get("k");          // miss
        cache.put("k", "v");
        cache.get("k");          // hit
        breaker.transitionToOpenState();
        cache.get("k");          // breaker open: Redis skipped

        assertThat(meters.counter("bank.cache.requests", "cache", "accounts", "result", "miss").count()).isEqualTo(1);
        assertThat(meters.counter("bank.cache.requests", "cache", "accounts", "result", "hit").count()).isEqualTo(1);
        assertThat(meters.counter("bank.cache.requests", "cache", "accounts", "result", "skipped").count()).isEqualTo(1);
        assertThat(meters.get("resilience4j.circuitbreaker.state").tag("state", "open").gauge().value()).isEqualTo(1);
    }

    @Test
    void configuredThresholds_reachTheBreaker() {
        CircuitBreakerConfig config = ResilientCacheManager.breaker(Duration.ofMillis(250), Duration.ofSeconds(5))
                .getCircuitBreakerConfig();
        assertThat(config.getSlowCallDurationThreshold()).isEqualTo(Duration.ofMillis(250));
        assertThat(config.getWaitIntervalFunctionInOpenState().apply(1)).isEqualTo(5_000L);
        CircuitBreakerConfig defaults = ResilientCacheManager.defaultBreaker().getCircuitBreakerConfig();
        assertThat(defaults.getSlowCallDurationThreshold()).isEqualTo(Duration.ofMillis(500));
        assertThat(defaults.getWaitIntervalFunctionInOpenState().apply(1)).isEqualTo(30_000L);
    }
}
