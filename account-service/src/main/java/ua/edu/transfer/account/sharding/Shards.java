package ua.edu.transfer.account.sharding;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.common.sharding.AccountShards;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Shards of account-db (app.sharding.*). An account lives in shard {@code (msb ^ lsb of its id) mod K}, together with
 * everything keyed by it: its reservations, bookings and deposits, and the outbox and processed_messages rows of the
 * steps that ran on it. A step that touches one account's shard runs there in one local transaction.
 * <p>
 * Each shard has a fail-fast breaker: after connection failures (half of the calls within 10 s, at least 5) calls to
 * that shard are refused with {@link ShardUnavailableException} for app.sharding.breaker.open-state (5 s; the shards
 * overlay uses 2 s) instead of each waiting for a connection, then a few calls probe it. Other shards are not affected.
 * <p>
 * Off by default (app.sharding.enabled=false): one database, K = 1, no shard context is ever set and every code path
 * behaves as without sharding.
 */
@Component
public class Shards {

    private final boolean enabled;
    private final List<String> urls;
    /** Fail-fast per shard: opens on connection failures, so calls to a database that is down are refused at once. */
    private final List<CircuitBreaker> breakers;

    @Autowired
    public Shards(@Value("${app.sharding.enabled:false}") boolean enabled, @Value("${app.sharding.urls:}") String urls,
                  @Value("${app.sharding.breaker.open-state:5s}") Duration breakerOpenState) {
        this(enabled, Arrays.stream(urls.split(",")).map(String::trim).filter(url -> !url.isEmpty()).toList(),
                breakerOpenState);
    }

    public Shards(boolean enabled, String urls) {
        this(enabled, urls, Duration.ofSeconds(5));
    }

    public Shards(boolean enabled, List<String> urls) {
        this(enabled, urls, Duration.ofSeconds(5));
    }

    /** @param breakerOpenState how long calls to an unreachable shard are refused before a few probe it again */
    public Shards(boolean enabled, List<String> urls, Duration breakerOpenState) {
        if (enabled && urls.isEmpty()) {
            throw new IllegalStateException("app.sharding.enabled=true needs app.sharding.urls (one JDBC URL per shard)");
        }
        this.enabled = enabled;
        this.urls = enabled ? List.copyOf(urls) : List.of();
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.TIME_BASED)
                .slidingWindowSize(10)                       // seconds
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50)
                .waitDurationInOpenState(breakerOpenState)
                .permittedNumberOfCallsInHalfOpenState(2)
                .recordException(Shards::isConnectionFailure) // business errors count as successful calls
                .build();
        this.breakers = IntStream.range(0, this.urls.size())
                .mapToObj(shard -> CircuitBreaker.of("account-shard-" + shard, config)).toList();
    }

    /** A shard is unavailable: its breaker refused the call, or its database could not be reached. */
    public static boolean unreachable(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof ShardUnavailableException) {
                return true;
            }
        }
        return isConnectionFailure(throwable);
    }

    /** The database could not be reached (as opposed to a query or business error). */
    static boolean isConnectionFailure(Throwable throwable) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof CannotGetJdbcConnectionException || cause instanceof CannotCreateTransactionException
                    || cause instanceof SQLTransientConnectionException || cause instanceof ConnectException
                    || cause instanceof SocketTimeoutException) {
                return true;
            }
            if (cause instanceof SQLException sql && sql.getSQLState() != null
                    && (sql.getSQLState().startsWith("08") || sql.getSQLState().startsWith("57P"))) {
                return true; // connection exception, server shutting down
            }
        }
        return false;
    }

    /** The shard's fail-fast breaker (metrics, tests). */
    public CircuitBreaker breaker(int shard) {
        return breakers.get(shard);
    }

    /** One database, no sharding (the default; unit tests). */
    public static Shards single() {
        return new Shards(false, List.of());
    }

    public boolean enabled() {
        return enabled;
    }

    public int count() {
        return enabled ? urls.size() : 1;
    }

    List<String> urls() {
        return urls;
    }

    /** The shard of an account. Stable: depends only on the id and the shard count. */
    public int of(UUID accountId) {
        if (!enabled) {
            return 0;
        }
        return AccountShards.of(accountId, count());
    }

    /** The shard of any other key (an IBAN in the registry). */
    public int ofKey(String key) {
        return enabled ? Math.floorMod(key.hashCode(), count()) : 0;
    }

    public boolean sameShard(UUID first, UUID second) {
        return of(first) == of(second);
    }

    public IntStream all() {
        return IntStream.range(0, count());
    }

    public void forEach(IntConsumer action) {
        all().forEach(action);
    }

    /**
     * Runs the work against one shard: transactions it starts, and repository or JDBC calls outside a transaction, use
     * that shard's database. Switching to another shard inside a transaction is refused: the transaction would keep
     * using the connection it already has.
     */
    public <T> T call(int shard, Supplier<T> work) {
        if (!enabled) {
            return work.get();
        }
        if (shard < 0 || shard >= count()) {
            throw new IllegalArgumentException("No shard " + shard + " (shards: " + count() + ")");
        }
        Integer current = ShardContext.current();
        if (!Objects.equals(current, shard) && TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Cannot switch from shard " + current + " to shard " + shard
                    + " inside a transaction");
        }
        Integer previous = ShardContext.set(shard);
        try {
            // a nested call in the same shard is part of the outer one: the breaker sees each call once
            return Objects.equals(previous, shard) ? work.get() : guarded(shard, work);
        } finally {
            ShardContext.set(previous);
        }
    }

    private <T> T guarded(int shard, Supplier<T> work) {
        CircuitBreaker breaker = breakers.get(shard);
        if (!breaker.tryAcquirePermission()) {
            throw new ShardUnavailableException(shard);
        }
        long start = System.nanoTime();
        try {
            T result = work.get();
            breaker.onSuccess(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            return result;
        } catch (RuntimeException | Error failure) {
            breaker.onError(System.nanoTime() - start, TimeUnit.NANOSECONDS, failure);
            throw failure;
        }
    }

    /**
     * A transaction in another shard while the current one stays open (it is suspended meanwhile, keeping its locks):
     * the step of a multi-shard command that must happen between two writes of its own shard.
     */
    public <T> T callInNewTransaction(int shard, TransactionTemplate requiresNew, TransactionCallback<T> work) {
        if (requiresNew.getPropagationBehavior() != TransactionDefinition.PROPAGATION_REQUIRES_NEW) {
            throw new IllegalArgumentException("A transaction in another shard needs PROPAGATION_REQUIRES_NEW");
        }
        if (!enabled) {
            return requiresNew.execute(work);
        }
        Integer previous = ShardContext.set(shard);
        try {
            return guarded(shard, () -> requiresNew.execute(work));
        } finally {
            ShardContext.set(previous);
        }
    }

    public void run(int shard, Runnable work) {
        call(shard, () -> {
            work.run();
            return null;
        });
    }
}
