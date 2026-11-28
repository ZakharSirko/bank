package ua.edu.transfer.account.sharding;

import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The application's DataSource with sharding on: a connection of the shard in {@link ShardContext}. Without a context
 * (startup schema validation, health checks, shard-agnostic infrastructure) it is shard 0.
 */
public class ShardRoutingDataSource extends AbstractRoutingDataSource {

    private final List<DataSource> shards;

    public ShardRoutingDataSource(List<DataSource> shards) {
        this.shards = List.copyOf(shards);
        Map<Object, Object> targets = new HashMap<>();
        for (int shard = 0; shard < shards.size(); shard++) {
            targets.put(shard, shards.get(shard));
        }
        setTargetDataSources(targets);
        setDefaultTargetDataSource(shards.get(0));
        setLenientFallback(false);
        afterPropertiesSet();
    }

    /** The shard's own pool (migrations, per-shard maintenance). */
    public List<DataSource> shards() {
        return shards;
    }

    @Override
    protected Object determineCurrentLookupKey() {
        Integer shard = ShardContext.current();
        return shard == null ? 0 : shard;
    }
}
