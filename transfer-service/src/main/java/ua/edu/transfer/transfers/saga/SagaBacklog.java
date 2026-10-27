package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.SagaProperties;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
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
 */
@Component
public class SagaBacklog {

    private static final Logger log = LoggerFactory.getLogger(SagaBacklog.class);
    /** Step-timeout stretch at full load: stepTimeout x (1 + STRETCH). */
    static final double STRETCH = 2.0;

    private final JdbcTemplate jdbc;
    private final SagaProperties props;
    private final AtomicLong inFlight = new AtomicLong();
    private final String query;

    public SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.props = props;
        this.query = "SELECT count(*) FROM transfers WHERE status IN (" + Arrays.stream(TransferStatus.values())
                .filter(TransferStatus::isWaitingForParticipant).map(status -> "'" + status.name() + "'")
                .collect(Collectors.joining(",")) + ")";
        Gauge.builder("bank.saga.in.flight", inFlight, AtomicLong::get)
                .description("Sagas waiting for participants").register(registry);
    }

    @Scheduled(fixedDelayString = "${transfer.saga.backlog-refresh-ms:500}")
    public void refresh() {
        try {
            Long count = jdbc.queryForObject(query, Long.class);
            inFlight.set(count == null ? 0 : count);
        } catch (DataAccessException exception) {
            log.debug("Saga backlog not refreshed: {}", exception.toString()); // keep the last known value
        }
    }

    public long inFlight() {
        return inFlight.get();
    }

    /** Whether to accept a new transfer. max-in-flight = 0 disables the limit. */
    public boolean saturated() {
        return props.maxInFlight() > 0 && inFlight.get() >= props.maxInFlight();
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
