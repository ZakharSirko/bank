package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Duration;
import java.time.Instant;

/**
 * Бізнес-метрики саги з мітками saga_version (v1/v2/v3) і saga_mode (для v3: speculative/conservative, інакше none):
 * <ul>
 *   <li>{@code bank.transfer.transitions{from,to,...}} - переходи станів;</li>
 *   <li>{@code bank.transfer.saga.duration{status,...}} - від створення до кінцевого стану (гістограма для p95);</li>
 *   <li>{@code bank.transfer.compensations{...}} - входи в компенсацію (зняття резерву);</li>
 *   <li>{@code bank.transfer.wasted.reservations} - v3: резерв, зроблений спекулятивно і знятий (антифрод відмовив);</li>
 *   <li>{@code bank.saga.messages{type,...}} - Kafka-повідомлення саги, надіслані transfer-service.</li>
 * </ul>
 */
@Component
public class SagaMetrics {

    private final MeterRegistry registry;

    public SagaMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    static String version(Transfer t) {
        return t.getSagaVersion().api();
    }

    static String mode(Transfer t) {
        return t.getSagaMode() == null ? "none" : t.getSagaMode().toLowerCase();
    }

    void transition(Transfer t, TransferStatus from, TransferStatus to, Instant at) {
        Counter.builder("bank.transfer.transitions")
                .description("Переходи станів саги переказу")
                .tag("from", from == null ? "NEW" : from.name())
                .tag("to", to.name())
                .tag("saga_version", version(t))
                .tag("saga_mode", mode(t))
                .register(registry)
                .increment();
        if (to == TransferStatus.COMPENSATING) {
            Counter.builder("bank.transfer.compensations").description("Входи в компенсацію (зняття резерву)")
                    .tag("saga_version", version(t)).tag("saga_mode", mode(t)).register(registry).increment();
        }
        if (to.isTerminal() && t.getCreatedAt() != null && t.getCompletedAt() != null && t.getCompletedAt().equals(at)) {
            Timer.builder("bank.transfer.saga.duration")
                    .description("Тривалість саги від створення переказу до кінцевого стану")
                    .tag("status", to.name())
                    .tag("saga_version", version(t))
                    .tag("saga_mode", mode(t))
                    .register(registry)
                    .record(Duration.between(t.getCreatedAt(), at));
        }
    }

    void wastedReservation(Transfer t) {
        Counter.builder("bank.transfer.wasted.reservations")
                .description("v3: спекулятивний резерв, знятий через відмову або перевірку антифроду")
                .tag("saga_version", version(t)).tag("saga_mode", mode(t)).register(registry).increment();
    }

    void message(Transfer t, String type) {
        Counter.builder("bank.saga.messages").description("Kafka-повідомлення саги, надіслані transfer-service")
                .tag("type", type).tag("saga_version", version(t)).tag("saga_mode", mode(t))
                .register(registry).increment();
    }

    void decision(String mode, String reason) {
        Counter.builder("bank.rass.decisions").description("v3: рішення про режим саги")
                .tag("saga_mode", mode.toLowerCase()).tag("reason", reason).register(registry).increment();
    }
}
