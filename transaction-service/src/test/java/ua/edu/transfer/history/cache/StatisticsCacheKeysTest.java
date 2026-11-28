package ua.edu.transfer.history.cache;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * The account version is read through the cache's circuit breaker: when Redis hangs, after a series of failures the key
 * is built without calling Redis (a miss without waiting), while invalidation still runs.
 */
class StatisticsCacheKeysTest {

    final UUID account = UUID.randomUUID();
    final StringRedisTemplate template = mock(StringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    final ValueOperations<String, String> ops = mock(ValueOperations.class);
    final CircuitBreaker breaker = CircuitBreaker.of("redis-cache", CircuitBreakerConfig.custom()
            .slidingWindowSize(10).minimumNumberOfCalls(5).failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofMinutes(1)).build());
    StatisticsCacheKeys keys;

    @BeforeEach
    void setUp() {
        when(template.opsForValue()).thenReturn(ops);
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        beans.registerSingleton("redis", template);
        beans.registerSingleton("redisCacheBreaker", breaker);
        keys = new StatisticsCacheKeys(beans.getBeanProvider(StringRedisTemplate.class),
                beans.getBeanProvider(CircuitBreaker.class), true);
    }

    @Test
    void versionIsPartOfKey() {
        when(ops.get(anyString())).thenReturn("7");

        assertThat(keys.key(account, "UAH", 5)).isEqualTo(account + ":v7:UAH:5");
        assertThat(breaker.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(1);
    }

    @Test
    void redisFailures_openSharedBreaker_thenVersionIsNotReadAtAll() {
        when(ops.get(anyString())).thenThrow(new RedisConnectionFailureException("Redis command timed out"));

        for (int attempt = 0; attempt < 5; attempt++) {
            assertThat(keys.key(account, "UAH")).contains(":vx"); // unknown version -> unique key
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        clearInvocations(ops);

        String first = keys.key(account, "UAH");
        String second = keys.key(account, "UAH");

        assertThat(first).isNotEqualTo(second).contains(":vx");
        verifyNoInteractions(ops);
    }

    @Test
    void invalidate_runsEvenWhenBreakerIsOpen() {
        breaker.transitionToOpenState();

        keys.invalidate(account);

        verify(ops).increment(StatisticsCacheKeys.VERSION_KEY_PREFIX + account);
    }

    @Test
    void invalidateFailure_isRecordedAndDoesNotThrow() {
        when(ops.increment(anyString())).thenThrow(new RedisConnectionFailureException("down"));

        keys.invalidate(account);

        assertThat(breaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
    }
}
