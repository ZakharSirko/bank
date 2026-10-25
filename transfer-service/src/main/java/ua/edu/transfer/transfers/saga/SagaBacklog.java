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
 * Скільки саг зараз чекають на учасників (усіх інстансів - рахується в БД, раз на refresh-interval). Два запобіжники від
 * перевантаження:
 * <ul>
 *   <li><b>допуск</b>: коли саг у дорозі не менше за max-in-flight, нові перекази отримують 429 - черга і затримка
 *       обмежені, а не ростуть без кінця;</li>
 *   <li><b>таймаут кроку з урахуванням черги</b>: при великій кількості саг у дорозі відповідь найімовірніше стоїть у
 *       черзі, а не загубилась, тож таймаут кроку подовжується (до ×3 при max-in-flight). Інакше повтори команд лише
 *       додавали б навантаження перевантаженій системі.</li>
 * </ul>
 */
@Component
public class SagaBacklog {

    private static final Logger log = LoggerFactory.getLogger(SagaBacklog.class);
    /** Подовження таймауту кроку при повному завантаженні: stepTimeout × (1 + STRETCH). */
    static final double STRETCH = 2.0;

    private final JdbcTemplate jdbc;
    private final SagaProperties props;
    private final AtomicLong inFlight = new AtomicLong();
    private final String query;

    public SagaBacklog(JdbcTemplate jdbc, SagaProperties props, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.props = props;
        this.query = "SELECT count(*) FROM transfers WHERE status IN (" + Arrays.stream(TransferStatus.values())
                .filter(TransferStatus::isWaitingForParticipant).map(s -> "'" + s.name() + "'")
                .collect(Collectors.joining(",")) + ")";
        Gauge.builder("bank.saga.in.flight", inFlight, AtomicLong::get)
                .description("Саги, що чекають на учасників").register(registry);
    }

    @Scheduled(fixedDelayString = "${transfer.saga.backlog-refresh-ms:500}")
    public void refresh() {
        try {
            Long n = jdbc.queryForObject(query, Long.class);
            inFlight.set(n == null ? 0 : n);
        } catch (DataAccessException e) {
            log.debug("Saga backlog not refreshed: {}", e.toString()); // лишаємо останнє відоме значення
        }
    }

    public long inFlight() {
        return inFlight.get();
    }

    /** Чи приймати новий переказ. max-in-flight = 0 вимикає обмеження. */
    public boolean saturated() {
        return props.maxInFlight() > 0 && inFlight.get() >= props.maxInFlight();
    }

    /** Таймаут кроку: базовий, подовжений пропорційно заповненню (саги в дорозі / max-in-flight). */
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
