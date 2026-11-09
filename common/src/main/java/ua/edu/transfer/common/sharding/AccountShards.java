package ua.edu.transfer.common.sharding;

import java.util.UUID;

/**
 * The shard of an account in a sharded account-db: (msb ^ lsb of the id) mod K, the same in every service (account-service
 * routes by it, transfer-service limits sagas in flight by it). In SQL (PostgreSQL), for an id column:
 * {@link #SQL_TEMPLATE} with %1$s the column and %2$d the shard count.
 */
public final class AccountShards {

    /** The same function in SQL: the two 64-bit halves of the id as signed bigints, XOR, floor modulo. */
    public static final String SQL_TEMPLATE = "mod(mod(('x' || substr(replace(%1$s::text, '-', ''), 1, 16))::bit(64)::bigint"
            + " # ('x' || substr(replace(%1$s::text, '-', ''), 17, 16))::bit(64)::bigint, %2$d) + %2$d, %2$d)";

    private AccountShards() {
    }

    public static int of(UUID accountId, int shards) {
        if (shards <= 1) {
            return 0;
        }
        return (int) Math.floorMod(accountId.getMostSignificantBits() ^ accountId.getLeastSignificantBits(), (long) shards);
    }

    /** SQL expression of the shard of an id column. */
    public static String sql(String column, int shards) {
        return String.format(SQL_TEMPLATE, column, shards);
    }
}
