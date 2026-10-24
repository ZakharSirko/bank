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
 * Ключі кешу статистики з версією рахунку ("generational keys").
 * <p>
 * Ключ = accountId + версія + параметри запиту. Нова подія для рахунку збільшує його версію (Redis INCR),
 * і всі закешовані агрегації цього рахунку одразу перестають читатися: перебирати чи видаляти ключі
 * не потрібно, старі записи зникнуть за TTL. Інші рахунки не зачіпаються.
 * <p>
 * Чому застарілі дані не потрапляють у кеш під новою версією: версія читається ДО обчислення агрегації,
 * а збільшується ПІСЛЯ запису в MongoDB. Запит, що побачив нову версію, почався після запису і бачить його.
 * Запит зі старою версією може покласти результат лише під старий ключ, який уже ніхто не читає.
 * <p>
 * Звернення до Redis проходять через той самий circuit breaker, що й кеш (бін redisCacheBreaker): коли він
 * відкритий, версія не читається (унікальний ключ = промах, без очікування таймауту), а збільшення версії
 * виконується завжди, як і evict у кеші, - пропущена інвалідація лишила б застарілу статистику до кінця TTL.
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

    /** Використовується в @Cacheable(key = "@statisticsCacheKeys.key(...)"). */
    public String key(UUID accountId, Object... params) {
        return accountId + ":v" + version(accountId) + ":"
                + Arrays.stream(params).map(String::valueOf).collect(Collectors.joining(":"));
    }

    /** Викликається після запису нової операції рахунку. */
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
        } catch (RuntimeException e) {
            if (cb != null && permitted) {
                cb.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, e);
            }
            // Redis недоступний: старі агрегації можуть віддаватися до кінця TTL.
            log.warn("Statistics cache of account {} not invalidated, may be stale up to TTL: {}", accountId, e.toString());
        }
    }

    private String version(UUID accountId) {
        CircuitBreaker cb = breaker.getIfAvailable();
        if (cb != null && !cb.tryAcquirePermission()) {
            return unknownVersion(); // breaker відкритий: Redis не чекаємо
        }
        long start = System.nanoTime();
        try {
            String v = redis.getObject().opsForValue().get(VERSION_KEY_PREFIX + accountId);
            if (cb != null) {
                cb.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            }
            return v == null ? "0" : v;
        } catch (RuntimeException e) {
            if (cb != null) {
                cb.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, e);
            }
            return unknownVersion();
        }
    }

    /** Версія невідома: унікальний ключ гарантує, що не буде прочитано застарілий запис. */
    private static String unknownVersion() {
        return "x" + UUID.randomUUID();
    }
}
