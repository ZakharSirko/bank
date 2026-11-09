package ua.edu.transfer.account.sharding;

/**
 * A shard's database is unreachable (its fail-fast breaker is open): the call is refused at once instead of waiting
 * for a connection. Answered with 503 + Retry-After over HTTP; a Kafka record is retried.
 */
public class ShardUnavailableException extends RuntimeException {

    private final int shard;

    public ShardUnavailableException(int shard) {
        super("Shard " + shard + " is unavailable");
        this.shard = shard;
    }

    public int shard() {
        return shard;
    }
}
