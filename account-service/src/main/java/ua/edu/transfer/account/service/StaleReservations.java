package ua.edu.transfer.account.service;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ua.edu.transfer.account.sharding.Shards;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Reservations held longer than app.reservations.stale-after (1 h): a saga that stopped with the funds reserved
 * (ACTION_REQUIRED, a stalled v2 transfer). Nothing is released automatically - the transfer's state decides that, an
 * operator resolves it - but the count is a metric (bank.reservations.stale, for an alert) and the rows are listed for
 * the operator, over every shard.
 */
@Component
public class StaleReservations {

    private static final Logger log = LoggerFactory.getLogger(StaleReservations.class);

    public record Stale(UUID transferId, UUID accountId, BigDecimal amount, String currency, Instant reservedAt) {
    }

    private final JdbcTemplate jdbc;
    private final Shards shards;
    private final Duration staleAfter;
    private final AtomicLong count = new AtomicLong();

    public StaleReservations(JdbcTemplate jdbc, Shards shards, MeterRegistry registry,
                             @Value("${app.reservations.stale-after:1h}") Duration staleAfter) {
        this.jdbc = jdbc;
        this.shards = shards;
        this.staleAfter = staleAfter;
        Gauge.builder("bank.reservations.stale", count, AtomicLong::get)
                .description("Reservations held longer than app.reservations.stale-after").register(registry);
    }

    @Scheduled(fixedDelayString = "${app.reservations.stale-check-interval:PT1M}", initialDelayString = "PT1M")
    public void refresh() {
        long total = 0;
        for (int shard = 0; shard < shards.count(); shard++) {
            try {
                Long found = shards.call(shard, () -> jdbc.queryForObject(
                        "SELECT count(*) FROM fund_reservations WHERE status = 'RESERVED' AND created_at < ?",
                        Long.class, cutoff()));
                total += found == null ? 0 : found;
            } catch (RuntimeException exception) {
                log.debug("Stale reservations of shard {} not counted: {}", shard, exception.toString());
            }
        }
        count.set(total);
    }

    /** The oldest stale reservations over all shards, at most limit. */
    public List<Stale> list(int limit) {
        List<Stale> all = new ArrayList<>();
        for (int shard = 0; shard < shards.count(); shard++) {
            all.addAll(shards.call(shard, () -> jdbc.query("""
                    SELECT transfer_id, account_id, amount, currency, created_at FROM fund_reservations
                    WHERE status = 'RESERVED' AND created_at < ? ORDER BY created_at LIMIT ?
                    """, (rs, row) -> new Stale(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                    rs.getBigDecimal(3), rs.getString(4), rs.getTimestamp(5).toInstant()), cutoff(), limit)));
        }
        all.sort(Comparator.comparing(Stale::reservedAt));
        return all.size() > limit ? all.subList(0, limit) : all;
    }

    long count() {
        return count.get();
    }

    private Timestamp cutoff() {
        return Timestamp.from(Instant.now().minus(staleAfter));
    }
}
