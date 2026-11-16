package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ua.edu.transfer.common.sharding.AccountShards;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.BiFunction;
import java.util.stream.Collectors;

/**
 * How many sagas are waiting for participants right now (all instances; counted in the database every refresh-interval).
 * Two overload safeguards:
 * <ul>
 *   <li><b>admission</b>: with at least max-in-flight sagas in flight new transfers get 429, so the queue and the latency
 *       stay bounded instead of growing without limit;</li>
 *   <li><b>queue-aware step timeout</b>: with many sagas in flight a reply is most likely queued, not lost, so the step
 *       timeout stretches (up to x3 at max-in-flight). Otherwise command retries would only add load to an overloaded system.</li>
 * </ul>
 * With a sharded account-db (transfer.saga.account-shards = K > 1) admission is per shard: each shard may have
 * limit / K sagas waiting on it. A saga counts against the shard it waits on - the beneficiary's while it credits, the
 * sender's otherwise - and a new transfer needs room in the shards of both its accounts. Transfers stuck on a shard
 * whose database is down then fill only that shard's share (also those from senders in other shards), and transfers
 * between the other shards are still accepted. K = 1 (default): one global limit.
 * <p>
 * The limit is max-in-flight (static, the default) or, with transfer.saga.admission.adaptive.enabled, an
 * {@link AdaptiveLimit} between floor and max-in-flight driven by the latency of the sagas that complete. Sharded and
 * adaptive: one adaptive limit per shard (between floor / K and max-in-flight / K), fed by the sagas of senders in
 * that shard, so a slow shard cuts only its own share instead of the admission of every shard.
 */
@Component
public class SagaBacklog {

    private static final Logger log = LoggerFactory.getLogger(SagaBacklog.class);
    /** Step-timeout stretch at full load: stepTimeout x (1 + STRETCH). */
    static final double STRETCH = 2.0;

    private final JdbcTemplate jdbc;
    private final SagaProperties props;
    private final int accountShards;
    private final AtomicLong inFlight = new AtomicLong();
    private final AtomicLongArray inFlightByShard;
    private final String query;
    /** Empty: the static limit (max-in-flight); otherwise one per shard (a single one without sharding). */
    private final AdaptiveLimit[] adaptive;

    public SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry) {
        this(jdbc, props, registry, 1);
    }

    public SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry, int accountShards) {
        this(jdbc, props, registry, accountShards, new AdaptiveLimit[0]);
    }

    @Autowired
    public SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry,
                       @Value("${transfer.saga.account-shards:1}") int accountShards,
                       @Value("${transfer.saga.admission.adaptive.enabled:false}") boolean adaptive,
                       @Value("${transfer.saga.admission.adaptive.floor:50}") int floor,
                       @Value("${transfer.saga.admission.adaptive.target-latency:1s}") Duration targetLatency,
                       @Value("${transfer.saga.admission.adaptive.increase-ratio:0.1}") double increaseRatio,
                       @Value("${transfer.saga.admission.adaptive.decrease:0.9}") double decrease,
                       @Value("${transfer.saga.admission.adaptive.warmup:30s}") Duration warmup) {
        this(jdbc, props, registry, accountShards, adaptive && props.maxInFlight() > 0
                ? adaptiveLimits(Math.max(1, accountShards), floor, props.maxInFlight(), (shardFloor, shardCeiling) ->
                        new AdaptiveLimit(shardFloor, shardCeiling, targetLatency, increaseRatio, decrease, warmup))
                : new AdaptiveLimit[0]);
    }

    /** Package-private: limits made by the caller, none (static) or one per shard. */
    SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry, int accountShards,
                AdaptiveLimit... adaptive) {
        this.jdbc = jdbc;
        this.props = props;
        this.accountShards = Math.max(1, accountShards);
        if (adaptive.length != 0 && adaptive.length != this.accountShards) {
            throw new IllegalArgumentException("Adaptive admission: one limit per account shard");
        }
        this.adaptive = adaptive;
        this.inFlightByShard = new AtomicLongArray(this.accountShards);
        String waiting = "status IN (" + Arrays.stream(TransferStatus.values())
                .filter(TransferStatus::isWaitingForParticipant).map(status -> "'" + status.name() + "'")
                .collect(Collectors.joining(",")) + ")";
        this.query = this.accountShards == 1
                ? "SELECT count(*) FROM transfers WHERE " + waiting
                // the shard the saga waits on: the beneficiary's while crediting, the sender's in every other step
                : "SELECT CASE WHEN status = 'CREDITING' THEN "
                        + AccountShards.sql("destination_account_id", this.accountShards) + " ELSE "
                        + AccountShards.sql("source_account_id", this.accountShards) + " END AS shard, count(*) "
                        + "FROM transfers WHERE " + waiting + " GROUP BY 1";
        Gauge.builder("bank.saga.in.flight", inFlight, AtomicLong::get)
                .description("Sagas waiting for participants").register(registry);
        Gauge.builder("bank.saga.admission.limit", this, SagaBacklog::limit)
                .description("Sagas in flight admitted at most (static max-in-flight or the adaptive limit)")
                .register(registry);
        for (int shard = 0; shard < this.accountShards && this.accountShards > 1; shard++) {
            int index = shard;
            Gauge.builder("bank.saga.in.flight.shard", inFlightByShard, counts -> counts.get(index))
                    .description("Sagas waiting for participants, by the sender's account shard")
                    .tag("shard", String.valueOf(shard)).register(registry);
            Gauge.builder("bank.saga.admission.limit.shard", this, backlog -> backlog.shareOf(index))
                    .description("Sagas in flight admitted at most from senders in this account shard")
                    .tag("shard", String.valueOf(shard)).register(registry);
        }
    }

    /**
     * One limit per shard: its ceiling is the static per-shard share (max-in-flight / K), its floor floor / K, so the
     * limits of all shards together stay between floor and max-in-flight.
     */
    static AdaptiveLimit[] adaptiveLimits(int shards, int floor, int maxInFlight, BiFunction<Integer, Integer, AdaptiveLimit> make) {
        int ceiling = Math.max(1, ceilDiv(maxInFlight, shards));
        int shardFloor = Math.min(ceiling, Math.max(1, ceilDiv(floor, shards)));
        AdaptiveLimit[] limits = new AdaptiveLimit[shards];
        for (int shard = 0; shard < shards; shard++) {
            limits[shard] = make.apply(shardFloor, ceiling);
        }
        return limits;
    }

    private static int ceilDiv(int value, int divisor) {
        return (value + divisor - 1) / divisor;
    }

    @Scheduled(fixedDelayString = "${transfer.saga.backlog-refresh-ms:500}")
    public void refresh() {
        for (AdaptiveLimit limit : adaptive) {
            limit.adjust();
        }
        try {
            if (accountShards == 1) {
                Long count = jdbc.queryForObject(query, Long.class);
                inFlight.set(count == null ? 0 : count);
                return;
            }
            long[] counts = new long[accountShards];
            List<long[]> rows = jdbc.query(query, (rs, rowNum) -> new long[]{rs.getLong(1), rs.getLong(2)});
            for (long[] row : rows) {
                counts[(int) row[0]] = row[1];
            }
            for (int shard = 0; shard < accountShards; shard++) {
                inFlightByShard.set(shard, counts[shard]);
            }
            inFlight.set(Arrays.stream(counts).sum());
        } catch (DataAccessException exception) {
            log.debug("Saga backlog not refreshed: {}", exception.toString()); // keep the last known value
        }
    }

    public long inFlight() {
        return inFlight.get();
    }

    /** The current limit of sagas in flight (0: none); sharded and adaptive: the sum of the shards' limits. */
    public int limit() {
        if (adaptive.length == 0) {
            return props.maxInFlight();
        }
        int sum = 0;
        for (AdaptiveLimit limit : adaptive) {
            sum += limit.current();
        }
        return sum;
    }

    /** How many sagas from senders in this shard may be in flight. */
    int shareOf(int shard) {
        return adaptive.length > 1 ? adaptive[shard].current() : Math.max(1, ceilDiv(limit(), accountShards));
    }

    /** A saga reached its final state after this long (feeds the adaptive limit of the sender's shard). */
    public void completed(UUID sourceAccountId, Duration latency) {
        if (adaptive.length == 1) {
            adaptive[0].observe(latency);
        } else if (adaptive.length > 1 && sourceAccountId != null) {
            adaptive[AccountShards.of(sourceAccountId, accountShards)].observe(latency);
        }
    }

    /** Whether to refuse new transfers (global limit). max-in-flight = 0 disables the limit. */
    public boolean saturated() {
        return props.maxInFlight() > 0 && inFlight.get() >= limit();
    }

    /** Whether to refuse a new transfer from this account: the share of its shard is used up (or the global limit). */
    public boolean saturated(UUID sourceAccountId) {
        return saturated(sourceAccountId, null);
    }

    /**
     * Whether to refuse a new transfer between these accounts: the share of the sender's or of the beneficiary's shard
     * is used up (it will wait on both). Without shards: the global limit.
     */
    public boolean saturated(UUID sourceAccountId, UUID destinationAccountId) {
        if (accountShards == 1 || sourceAccountId == null) {
            return saturated();
        }
        if (props.maxInFlight() <= 0) {
            return false;
        }
        if (full(AccountShards.of(sourceAccountId, accountShards))) {
            return true;
        }
        return destinationAccountId != null && full(AccountShards.of(destinationAccountId, accountShards));
    }

    private boolean full(int shard) {
        return inFlightByShard.get(shard) >= shareOf(shard);
    }

    /** Step timeout: the base one, stretched in proportion to the load (sagas in flight / max-in-flight). */
    public Duration stepTimeout() {
        return stretch(props.stepTimeout(), inFlight.get(), props.maxInFlight());
    }

    static Duration stretch(Duration base, long inFlight, int maxInFlight) {
        if (maxInFlight <= 0 || inFlight <= 0) {
            return base;
        }
        double load = Math.min(1.0, (double) inFlight / maxInFlight);
        return Duration.ofMillis(Math.round(base.toMillis() * (1 + STRETCH * load)));
    }
}
