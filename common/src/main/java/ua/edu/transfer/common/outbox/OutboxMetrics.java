package ua.edu.transfer.common.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Outbox backlog: unpublished messages and the age of the oldest one. Both growing means Kafka is down or the publisher
 * cannot keep up, i.e. saga messages are delayed. Evaluated on scrape; the partial indexes on published_at IS NULL keep
 * the queries cheap.
 */
@Component
// a sharded service (app.sharding.enabled) registers the same gauges per shard database itself
@ConditionalOnExpression("!${app.sharding.enabled:false}")
public class OutboxMetrics implements MeterBinder {

    private final JdbcTemplate jdbc;

    public OutboxMetrics(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("bank.outbox.pending", this,
                        metrics -> metrics.query("SELECT count(*) FROM outbox_events WHERE published_at IS NULL"))
                .description("Unpublished outbox events")
                .register(registry);
        Gauge.builder("bank.outbox.oldest.age", this, metrics -> metrics.query(
                        "SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0) FROM outbox_events WHERE published_at IS NULL"))
                .description("Age of the oldest unpublished outbox event")
                .baseUnit("seconds")
                .register(registry);
    }

    private double query(String sql) {
        try {
            Number value = jdbc.queryForObject(sql, Number.class);
            return value == null ? 0 : value.doubleValue();
        } catch (DataAccessException exception) {
            return Double.NaN; // DB unavailable: "no data" rather than a misleading zero
        }
    }
}
