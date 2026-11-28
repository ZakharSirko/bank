package ua.edu.transfer.account.sharding;

/**
 * The shard the current thread works with. {@link ShardRoutingDataSource} hands out connections of this shard, so it
 * must be set before a transaction starts (a transaction keeps the connection it began with). Set and restored only
 * through {@link Shards#call}.
 */
public final class ShardContext {

    private static final ThreadLocal<Integer> CURRENT = new ThreadLocal<>();

    private ShardContext() {
    }

    /** @return the shard index, or null outside any shard (infrastructure: startup, health checks) */
    public static Integer current() {
        return CURRENT.get();
    }

    /** @return the previous value, to be restored with another call */
    static Integer set(Integer shard) {
        Integer previous = CURRENT.get();
        if (shard == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(shard);
        }
        return previous;
    }
}
