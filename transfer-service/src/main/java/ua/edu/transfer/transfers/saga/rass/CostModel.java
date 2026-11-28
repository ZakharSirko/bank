package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;
import ua.edu.transfer.transfers.config.RassProperties;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Measured costs for the RASS decision rule (EWMA, weight w for a new observation):
 * <ul>
 *   <li>dL: the latency gain of running in parallel. In sequence the fraud check and the reservation take F + R, in
 *       parallel max(F, R), so the gain is min(F, R) = min(fraud latency EWMA, reserve latency EWMA). (The first model
 *       used dL = F, which only holds for F &lt;= R; with a slow fraud check and a fast reservation the gain is much smaller.)</li>
 *   <li>C_comp: the cost of a wasted speculation = release latency EWMA + the time the client's money was held for
 *       nothing (about dL: the reservation lives until the fraud refusal arrives) + k * c_msg for the extra messages.</li>
 * </ul>
 * Values live in the instance's memory (they adapt fast; after a restart they start from the configured values).
 * <p>
 * <b>Cold start</b> (saga.v3.cold-start-calibration, on by default): the initial values are only placeholders until the
 * first measurement, so the first measurement replaces them instead of being blended in by the EWMA (otherwise 10
 * measurements hardly move 800 ms towards the real tens of milliseconds). Without failures there are no compensations to
 * measure the release latency from, so until the first compensation it is estimated by the reserve latency: the same
 * participant (account-service) and the same command/reply exchange. Without this C_comp stayed at the initial 700 ms + dL
 * and v3 speculated less often than the measured costs justify. The decision rule is unchanged; only its inputs are.
 */
@Component
public class CostModel {

    /**
     * A latency estimate in ms and whether it has been measured at least once (otherwise it is the configured initial value).
     */
    record Estimate(double ms, boolean measured) {
    }

    private final RassProperties props;
    private final AtomicReference<Estimate> fraudLatency;
    private final AtomicReference<Estimate> releaseLatency;
    private final AtomicReference<Estimate> reserveLatency;

    public CostModel(RassProperties props, MeterRegistry registry) {
        this.props = props;
        this.fraudLatency = new AtomicReference<>(prior(props.initialFraudLatency()));
        this.releaseLatency = new AtomicReference<>(prior(props.initialReleaseLatency()));
        this.reserveLatency = new AtomicReference<>(prior(props.initialReserveLatency()));
        Gauge.builder("bank.rass.latency.gain", this, CostModel::latencyGainMs).baseUnit("milliseconds")
                .description("v3: ΔL = min(fraud latency EWMA, reserve latency EWMA)").register(registry);
        Gauge.builder("bank.rass.compensation.cost", this, CostModel::compensationCostMs).baseUnit("milliseconds")
                .description("v3: C_comp, the cost of a wasted speculation").register(registry);
    }

    /** Back to the initial values (tests; a clean start of a measurement series). */
    public void reset() {
        fraudLatency.set(prior(props.initialFraudLatency()));
        releaseLatency.set(prior(props.initialReleaseLatency()));
        reserveLatency.set(prior(props.initialReserveLatency()));
    }

    public void observeFraudLatency(Duration latency) {
        fraudLatency.updateAndGet(estimate -> observe(estimate, latency.toMillis()));
    }

    public void observeReserveLatency(Duration latency) {
        reserveLatency.updateAndGet(estimate -> observe(estimate, latency.toMillis()));
    }

    public void observeReleaseLatency(Duration latency) {
        releaseLatency.updateAndGet(estimate -> observe(estimate, latency.toMillis()));
    }

    /** EWMA; with cold-start calibration the first measurement replaces the initial value. */
    private Estimate observe(Estimate current, double observed) {
        if (props.coldStartCalibration() && !current.measured()) {
            return new Estimate(observed, true);
        }
        return new Estimate((1 - props.ewmaWeight()) * current.ms() + props.ewmaWeight() * observed, true);
    }

    public double latencyGainMs() {
        return Math.min(fraudLatency.get().ms(), reserveLatency.get().ms());
    }

    public double compensationCostMs() {
        return releaseLatencyMs() + fraudLatency.get().ms() + props.wastedMessages() * props.messageCost().toMillis();
    }

    /** Release latency; with calibration it equals the measured reserve latency until the first compensation. */
    private double releaseLatencyMs() {
        Estimate release = releaseLatency.get();
        Estimate reserve = reserveLatency.get();
        return props.coldStartCalibration() && !release.measured() && reserve.measured() ? reserve.ms() : release.ms();
    }

    private static Estimate prior(Duration initial) {
        return new Estimate(initial.toMillis(), false);
    }
}
