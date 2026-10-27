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
 * <p>
 * <b>Холодний старт</b> (saga.v3.cold-start-calibration, типово увімкнено): початкові значення - лише заглушка до першого
 * виміру, тож перший вимір замінює її, а не змішується з нею через EWMA (інакше 10 вимірів поспіль майже не зрушують
 * 800 мс до реальних десятків мілісекунд). Затримку зняття резерву без відмов виміряти нема з чого - компенсацій немає,
 * - тож до першої компенсації вона оцінюється затримкою резерву: той самий учасник (account-service) і такий самий обмін
 * команда-відповідь. Без цього C_comp лишався на початкових 700 мс + ΔL, і v3 спекулювала рідше, ніж виправдовують виміряні
 * витрати. Правило рішення не змінюється - лише оцінки, які в нього підставляються.
 */
@Component
public class CostModel {

    /** Оцінка затримки, мс, і чи вже є хоч один вимір (без нього - початкове значення з налаштувань). */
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
                .description("v3: ΔL = min(EWMA затримки антифроду, EWMA затримки резерву)").register(registry);
        Gauge.builder("bank.rass.compensation.cost", this, CostModel::compensationCostMs).baseUnit("milliseconds")
                .description("v3: C_comp - вартість марної спекуляції").register(registry);
    }

    /** Повернення до початкових значень (тести; чистий старт серії вимірювань). */
    public void reset() {
        fraudLatency.set(prior(props.initialFraudLatency()));
        releaseLatency.set(prior(props.initialReleaseLatency()));
        reserveLatency.set(prior(props.initialReserveLatency()));
    }

    public void observeFraudLatency(Duration d) {
        fraudLatency.updateAndGet(e -> observe(e, d.toMillis()));
    }

    public void observeReserveLatency(Duration d) {
        reserveLatency.updateAndGet(e -> observe(e, d.toMillis()));
    }

    public void observeReleaseLatency(Duration d) {
        releaseLatency.updateAndGet(e -> observe(e, d.toMillis()));
    }

    /** EWMA; з калібруванням холодного старту перший вимір замінює початкове значення. */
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

    /** Затримка зняття резерву; з калібруванням - до першої компенсації дорівнює виміряній затримці резерву. */
    private double releaseLatencyMs() {
        Estimate release = releaseLatency.get();
        Estimate reserve = reserveLatency.get();
        return props.coldStartCalibration() && !release.measured() && reserve.measured() ? reserve.ms() : release.ms();
    }

    private static Estimate prior(Duration initial) {
        return new Estimate(initial.toMillis(), false);
    }
}
