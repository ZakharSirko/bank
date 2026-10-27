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
 * Saga business metrics tagged saga_version (v1/v2/v3) and saga_mode (v3: speculative/conservative, otherwise none):
 * <ul>
 *   <li>{@code bank.transfer.transitions{from,to,...}}: state transitions;</li>
 *   <li>{@code bank.transfer.saga.duration{status,...}}: creation to terminal state (histogram for p95);</li>
 *   <li>{@code bank.transfer.compensations{...}}: entries into compensation (reservation release);</li>
 *   <li>{@code bank.transfer.wasted.reservations}: v3, a speculative reservation that was released (fraud refused);</li>
 *   <li>{@code bank.saga.messages{type,...}}: saga Kafka messages sent by transfer-service.</li>
 * </ul>
 */
@Component
public class SagaMetrics {

    private final MeterRegistry registry;

    public SagaMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    static String version(Transfer transfer) {
        return transfer.getSagaVersion().api();
    }

    static String mode(Transfer transfer) {
        return transfer.getSagaMode() == null ? "none" : transfer.getSagaMode().toLowerCase();
    }

    void transition(Transfer transfer, TransferStatus from, TransferStatus to, Instant at) {
        Counter.builder("bank.transfer.transitions")
                .description("State transitions of the transfer saga")
                .tag("from", from == null ? "NEW" : from.name())
                .tag("to", to.name())
                .tag("saga_version", version(transfer))
                .tag("saga_mode", mode(transfer))
                .register(registry)
                .increment();
        if (to == TransferStatus.COMPENSATING) {
            Counter.builder("bank.transfer.compensations").description("Entries into compensation (reservation release)")
                    .tag("saga_version", version(transfer)).tag("saga_mode", mode(transfer)).register(registry).increment();
        }
        if (to.isTerminal() && transfer.getCreatedAt() != null && transfer.getCompletedAt() != null
                && transfer.getCompletedAt().equals(at)) {
            Timer.builder("bank.transfer.saga.duration")
                    .description("Saga duration from transfer creation to a terminal state")
                    .tag("status", to.name())
                    .tag("saga_version", version(transfer))
                    .tag("saga_mode", mode(transfer))
                    .register(registry)
                    .record(Duration.between(transfer.getCreatedAt(), at));
        }
    }

    void wastedReservation(Transfer transfer) {
        Counter.builder("bank.transfer.wasted.reservations")
                .description("v3: a speculative reservation released because of a fraud refusal or review")
                .tag("saga_version", version(transfer)).tag("saga_mode", mode(transfer)).register(registry).increment();
    }

    void message(Transfer transfer, String type) {
        Counter.builder("bank.saga.messages").description("Saga Kafka messages sent by transfer-service")
                .tag("type", type).tag("saga_version", version(transfer)).tag("saga_mode", mode(transfer))
                .register(registry).increment();
    }

    void decision(String mode, String reason) {
        Counter.builder("bank.rass.decisions").description("v3: saga mode decisions")
                .tag("saga_mode", mode.toLowerCase()).tag("reason", reason).register(registry).increment();
    }
}
