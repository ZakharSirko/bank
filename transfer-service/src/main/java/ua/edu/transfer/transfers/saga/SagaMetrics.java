package ua.edu.transfer.transfers.saga;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.domain.Transfer;
import ua.edu.transfer.transfers.domain.TransferStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
    /** Meters by name and tags: registered once, then only looked up (no builder and tag sorting per transition). */
    private final Map<List<String>, Counter> counters = new ConcurrentHashMap<>();
    private final Map<List<String>, Timer> timers = new ConcurrentHashMap<>();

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
        counter("bank.transfer.transitions", "State transitions of the transfer saga",
                "from", from == null ? "NEW" : from.name(), "to", to.name(),
                "saga_version", version(transfer), "saga_mode", mode(transfer)).increment();
        if (to == TransferStatus.COMPENSATING) {
            counter("bank.transfer.compensations", "Entries into compensation (reservation release)",
                    "saga_version", version(transfer), "saga_mode", mode(transfer)).increment();
        }
        if (to.isTerminal() && transfer.getCreatedAt() != null && transfer.getCompletedAt() != null
                && transfer.getCompletedAt().equals(at)) {
            String[] tags = {"status", to.name(), "saga_version", version(transfer), "saga_mode", mode(transfer)};
            timers.computeIfAbsent(key("bank.transfer.saga.duration", tags), key -> Timer.builder("bank.transfer.saga.duration")
                            .description("Saga duration from transfer creation to a terminal state")
                            .tags(tags).register(registry))
                    .record(Duration.between(transfer.getCreatedAt(), at));
        }
    }

    void wastedReservation(Transfer transfer) {
        counter("bank.transfer.wasted.reservations", "v3: a speculative reservation released because of a fraud refusal or review",
                "saga_version", version(transfer), "saga_mode", mode(transfer)).increment();
    }

    void message(Transfer transfer, String type) {
        counter("bank.saga.messages", "Saga Kafka messages sent by transfer-service",
                "type", type, "saga_version", version(transfer), "saga_mode", mode(transfer)).increment();
    }

    void decision(String mode, String reason) {
        counter("bank.rass.decisions", "v3: saga mode decisions", "saga_mode", mode.toLowerCase(), "reason", reason)
                .increment();
    }

    private Counter counter(String name, String description, String... tags) {
        return counters.computeIfAbsent(key(name, tags),
                key -> Counter.builder(name).description(description).tags(tags).register(registry));
    }

    private static List<String> key(String name, String... tags) {
        List<String> key = new ArrayList<>(tags.length + 1);
        key.add(name);
        key.addAll(Arrays.asList(tags));
        return key;
    }
}
