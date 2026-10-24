package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Duration;
import java.time.Instant;

/**
 * Бізнес-метрики саги:
 * <ul>
 *   <li>{@code bank.transfer.transitions{from,to}} - переходи станів (частка REJECTED, MANUAL_REVIEW, ACTION_REQUIRED);</li>
 *   <li>{@code bank.transfer.saga.duration{status}} - час від створення переказу до кінцевого стану (гістограма для p95).</li>
 * </ul>
 */
@Component
public class SagaMetrics {

    private final MeterRegistry registry;

    public SagaMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    void transition(TransferStatus from, TransferStatus to, Instant createdAt, Instant at) {
        Counter.builder("bank.transfer.transitions")
                .description("Переходи станів саги переказу")
                .tag("from", from == null ? "NEW" : from.name())
                .tag("to", to.name())
                .register(registry)
                .increment();
        if (to.isTerminal() && createdAt != null) {
            Timer.builder("bank.transfer.saga.duration")
                    .description("Тривалість саги від створення переказу до кінцевого стану")
                    .tag("status", to.name())
                    .register(registry)
                    .record(Duration.between(createdAt, at));
        }
    }
}
