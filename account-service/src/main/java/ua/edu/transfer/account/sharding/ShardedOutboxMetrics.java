package ua.edu.transfer.account.sharding;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Sharding on: the outbox backlog gauges of the common OutboxMetrics (same names), one per shard database, tagged
 * shard=N. A growing backlog in one shard shows which database (or its publisher) is behind.
 */
public class ShardedOutboxMetrics implements MeterBinder {

    private final Shards shards;
    private final JdbcTemplate jdbc;

    public ShardedOutboxMetrics(Shards shards, JdbcTemplate jdbc) {
        this.shards = shards;
        this.jdbc = jdbc;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        for (int shard = 0; shard < shards.count(); shard++) {
            int index = shard;
            Gauge.builder("bank.outbox.pending", this, metrics -> metrics.query(index,
                            "SELECT count(*) FROM outbox_events WHERE published_at IS NULL"))
                    .description("Unpublished outbox events")
                    .tag("shard", String.valueOf(shard))
                    .register(registry);
            Gauge.builder("bank.outbox.oldest.age", this, metrics -> metrics.query(index,
                            "SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0) FROM outbox_events "
                                    + "WHERE published_at IS NULL"))
                    .description("Age of the oldest unpublished outbox event")
                    .baseUnit("seconds")
                    .tag("shard", String.valueOf(shard))
                    .register(registry);
        }
    }

    private double query(int shard, String sql) {
        try {
            Number value = shards.call(shard, () -> jdbc.queryForObject(sql, Number.class));
            return value == null ? 0 : value.doubleValue();
        } catch (DataAccessException | ShardUnavailableException exception) {
            return Double.NaN; // the shard's database is unavailable: "no data" rather than a misleading zero
        }
    }
}
