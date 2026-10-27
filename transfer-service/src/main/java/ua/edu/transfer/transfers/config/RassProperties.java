package ua.edu.transfer.transfers.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.math.BigDecimal;
import java.time.Duration;

/**
 * Налаштування v3 - Risk-Adaptive Speculative Saga (saga.v3.*).
 *
 * @param mode           ADAPTIVE - рішення за моделлю; ALWAYS_SPECULATIVE / ALWAYS_CONSERVATIVE - фіксовані політики (абляція)
 * @param exploration    як ADAPTIVE досліджує: THOMPSON - правило застосовується до p̃ ~ Beta(α, β) кошика (дослідження згасає,
 *                       коли апостеріорний розподіл концентрується); EPSILON - правило до p̂, з імовірністю ε - випадковий режим
 * @param lambda         λ у правилі «спекулювати, якщо p̂·C_comp &lt; λ·ΔL»: вага виграшу в затримці проти вартості компенсації
 * @param epsilon        частка випадкових рішень (ε-дослідження), щоб обидва режими отримували спостереження
 * @param decay          γ - коефіцієнт забування апостеріорних лічильників на кожне оновлення
 * @param priorAlpha     α0 апріорного Beta(α0, β0): p̂0 = α0 / (α0 + β0)
 * @param priorBeta      β0
 * @param ewmaWeight     вага нового спостереження в EWMA затримок (ΔL і C_comp)
 * @param initialFraudLatency     початкове ΔL до перших вимірювань
 * @param initialReleaseLatency   початкова затримка компенсації (зняття резерву) до перших вимірювань
 * @param initialReserveLatency   початкова затримка резерву до перших вимірювань (ΔL = min(антифрод, резерв))
 * @param messageCost    «вартість» одного зайвого Kafka-повідомлення в одиницях часу
 * @param wastedMessages скільки зайвих повідомлень коштує марна спекуляція (ReserveFunds, FundsReserved, ReleaseFunds, FundsReleased)
 * @param reviewHoldTimeout скільки тримати резерв переказу на ручній перевірці (режим SPECULATIVE)
 * @param bucketSmall    межі кошиків суми (у валюті UAH; для USD/EUR ділиться на usdRate): &lt;small, &lt;medium, &lt;large, ≥large
 * @param coldStartCalibration холодний старт моделі витрат: перше виміряне значення замінює початкове (а не змішується з
 *                       ним через EWMA), а затримка зняття резерву до першої компенсації оцінюється затримкою резерву
 *                       (той самий учасник і такий самий обмін); false - початкові значення з налаштувань, як раніше
 */
@ConfigurationProperties("saga.v3")
public record RassProperties(
        @DefaultValue("ADAPTIVE") Mode mode,
        @DefaultValue("0.2") double lambda,
        @DefaultValue("0.05") double epsilon,
        @DefaultValue("0.99") double decay,
        @DefaultValue("1") double priorAlpha,
        @DefaultValue("9") double priorBeta,
        @DefaultValue("0.1") double ewmaWeight,
        @DefaultValue("800ms") Duration initialFraudLatency,
        @DefaultValue("700ms") Duration initialReleaseLatency,
        @DefaultValue("800ms") Duration initialReserveLatency,
        @DefaultValue("5ms") Duration messageCost,
        @DefaultValue("4") int wastedMessages,
        @DefaultValue("24h") Duration reviewHoldTimeout,
        @DefaultValue("1000") BigDecimal bucketSmall,
        @DefaultValue("10000") BigDecimal bucketMedium,
        @DefaultValue("50000") BigDecimal bucketLarge,
        @DefaultValue("40") BigDecimal usdRate,
        @DefaultValue("THOMPSON") Exploration exploration,
        @DefaultValue("true") boolean coldStartCalibration
) {
    public enum Mode { ADAPTIVE, ALWAYS_SPECULATIVE, ALWAYS_CONSERVATIVE }

    public enum Exploration { THOMPSON, EPSILON }
}
