package ua.edu.transfer.account.sharding;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Shards of account-db (app.sharding.*). An account lives in shard {@code (msb ^ lsb of its id) mod K}, together with
 * everything keyed by it: its reservations, bookings and deposits, and the outbox and processed_messages rows of the
 * steps that ran on it. A step that touches one account's shard runs there in one local transaction.
 * <p>
 * Off by default (app.sharding.enabled=false): one database, K = 1, no shard context is ever set and every code path
 * behaves as without sharding.
 */
@Component
public class Shards {

    private final boolean enabled;
    private final List<String> urls;

    @Autowired
    public Shards(@Value("${app.sharding.enabled:false}") boolean enabled, @Value("${app.sharding.urls:}") String urls) {
        this(enabled, Arrays.stream(urls.split(",")).map(String::trim).filter(url -> !url.isEmpty()).toList());
    }

    public Shards(boolean enabled, List<String> urls) {
        if (enabled && urls.isEmpty()) {
            throw new IllegalStateException("app.sharding.enabled=true needs app.sharding.urls (one JDBC URL per shard)");
        }
        this.enabled = enabled;
        this.urls = enabled ? List.copyOf(urls) : List.of();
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
        return (int) Math.floorMod(accountId.getMostSignificantBits() ^ accountId.getLeastSignificantBits(), (long) count());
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
            return work.get();
        } finally {
            ShardContext.set(previous);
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
            return requiresNew.execute(work);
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
