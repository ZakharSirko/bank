package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.RassProperties;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Виміряні витрати для правила рішення RASS (EWMA з вагою w нового спостереження):
 * <ul>
 *   <li>ΔL - виграш у затримці від паралельного виконання. Послідовно антифрод і резерв тривають F + R, паралельно -
 *       max(F, R), тож виграш = min(F, R) = min(EWMA затримки антифроду, EWMA затримки резерву). (Перша версія моделі
 *       брала ΔL = F; це правильно лише при F ≤ R - коли антифрод повільний, а резерв швидкий, виграш значно менший.)</li>
 *   <li>C_comp - вартість марної спекуляції = EWMA затримки зняття резерву + час, протягом якого кошти клієнта
 *       даремно утримувались (≈ ΔL: резерв живе, доки не прийде відмова антифроду) + k·c_msg за зайві повідомлення.</li>
 * </ul>
 * Значення - у пам'яті інстансу (швидко адаптуються; після рестарту - початкові з налаштувань).
 */
@Component
public class CostModel {

    private final RassProperties props;
    private final AtomicReference<Double> fraudLatencyMs;
    private final AtomicReference<Double> releaseLatencyMs;
    private final AtomicReference<Double> reserveLatencyMs;

    public CostModel(RassProperties props, MeterRegistry registry) {
        this.props = props;
        this.fraudLatencyMs = new AtomicReference<>((double) props.initialFraudLatency().toMillis());
        this.releaseLatencyMs = new AtomicReference<>((double) props.initialReleaseLatency().toMillis());
        this.reserveLatencyMs = new AtomicReference<>((double) props.initialReserveLatency().toMillis());
        Gauge.builder("bank.rass.latency.gain", this, CostModel::latencyGainMs).baseUnit("milliseconds")
                .description("v3: ΔL = min(EWMA затримки антифроду, EWMA затримки резерву)").register(registry);
        Gauge.builder("bank.rass.compensation.cost", this, CostModel::compensationCostMs).baseUnit("milliseconds")
                .description("v3: C_comp - вартість марної спекуляції").register(registry);
    }

    /** Повернення до початкових значень (тести; чистий старт серії вимірювань). */
    public void reset() {
        fraudLatencyMs.set((double) props.initialFraudLatency().toMillis());
        releaseLatencyMs.set((double) props.initialReleaseLatency().toMillis());
        reserveLatencyMs.set((double) props.initialReserveLatency().toMillis());
    }

    public void observeFraudLatency(Duration d) {
        fraudLatencyMs.updateAndGet(v -> ewma(v, d.toMillis()));
    }

    public void observeReserveLatency(Duration d) {
        reserveLatencyMs.updateAndGet(v -> ewma(v, d.toMillis()));
    }

    public void observeReleaseLatency(Duration d) {
        releaseLatencyMs.updateAndGet(v -> ewma(v, d.toMillis()));
    }

    private double ewma(double current, double observed) {
        return (1 - props.ewmaWeight()) * current + props.ewmaWeight() * observed;
    }

    public double latencyGainMs() {
        return Math.min(fraudLatencyMs.get(), reserveLatencyMs.get());
    }

    public double compensationCostMs() {
        return releaseLatencyMs.get() + fraudLatencyMs.get() + props.wastedMessages() * props.messageCost().toMillis();
    }
}
