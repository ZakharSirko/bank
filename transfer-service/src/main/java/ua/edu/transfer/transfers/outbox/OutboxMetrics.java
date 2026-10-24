package ua.edu.transfer.transfers.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Відставання outbox: скільки подій ще не опубліковано і скільки секунд чекає найстаріша з них.
 * Зростання обох означає, що Kafka недоступна або publisher не встигає - повідомлення учасникам саги затримуються.
 * Значення рахуються під час збору метрик (часткові індекси за published_at IS NULL роблять запити дешевими).
 */
@Component
public class OutboxMetrics implements MeterBinder {

    private final JdbcTemplate jdbc;

    public OutboxMetrics(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("bank.outbox.pending", this,
                        m -> m.query("SELECT count(*) FROM outbox_events WHERE published_at IS NULL"))
                .description("Неопубліковані події outbox")
                .register(registry);
        Gauge.builder("bank.outbox.oldest.age", this, m -> m.query(
                        "SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0) FROM outbox_events WHERE published_at IS NULL"))
                .description("Вік найстарішої неопублікованої події outbox")
                .baseUnit("seconds")
                .register(registry);
    }

    private double query(String sql) {
        try {
            Number value = jdbc.queryForObject(sql, Number.class);
            return value == null ? 0 : value.doubleValue();
        } catch (DataAccessException e) {
            return Double.NaN; // БД недоступна: краще «немає даних», ніж хибний нуль
        }
    }
}
