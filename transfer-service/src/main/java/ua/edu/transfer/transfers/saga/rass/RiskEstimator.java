package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ua.edu.transfer.transfers.config.RassProperties;
import ua.edu.transfer.transfers.domain.CurrencyCode;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Онлайн-оцінка ризику невдачі саги на кроці «антифрод / кошти»: Beta-Bernoulli для кожного кошика ознак.
 * <p>
 * Кошик = сума (4 інтервали) × чи відомий отримувач ініціатору (2) - ознаки, доступні локально до будь-якого
 * виклику інших сервісів. Апостеріорний Beta(α, β), оцінка p̂ = α / (α + β), апріорі Beta(α0, β0) (за замовчуванням
 * Beta(1, 9), p̂0 = 0,1). Після кожного переказу v3 із відомим результатом (x = 1 - відмова або ручна перевірка
 * антифроду чи брак коштів, x = 0 - успіх):
 * <pre>
 *   α ← α0 + γ·(α − α0) + x,    β ← β0 + γ·(β − β0) + (1 − x)
 * </pre>
 * тобто накопичені свідчення згасають з коефіцієнтом γ (експоненційне забування, адаптація до дрейфу), а апріорі
 * лишається базою. Ефективний розмір пам'яті ≈ 1 / (1 − γ) спостережень (γ = 0,99 → ~100).
 * Лічильники - у таблиці saga_risk_stats (спільні для всіх інстансів, оновлення атомарне одним UPSERT).
 */
@Component
public class RiskEstimator {

    private static final List<String> AMOUNT_BUCKETS = List.of("lt1k", "1k-10k", "10k-50k", "ge50k");

    private final JdbcTemplate jdbc;
    private final RassProperties props;
    private final Map<String, Double> lastEstimate = new ConcurrentHashMap<>();

    public RiskEstimator(JdbcTemplate jdbc, RassProperties props, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.props = props;
        for (String amount : AMOUNT_BUCKETS) {
            for (String recipient : List.of("known", "new")) {
                String bucket = amount + "|" + recipient;
                lastEstimate.put(bucket, prior());
                Gauge.builder("bank.rass.risk.estimate", lastEstimate, m -> m.getOrDefault(bucket, prior()))
                        .description("v3: поточна оцінка ризику p̂ для кошика ознак")
                        .tag("bucket", bucket).register(registry);
            }
        }
    }

    public double prior() {
        return props.priorAlpha() / (props.priorAlpha() + props.priorBeta());
    }

    /** Кошик ознак: інтервал суми (у гривневому еквіваленті) і чи відомий отримувач. */
    public String bucket(BigDecimal amount, CurrencyCode currency, boolean knownRecipient) {
        BigDecimal uah = currency == CurrencyCode.UAH ? amount : amount.multiply(props.usdRate());
        String a = uah.compareTo(props.bucketSmall()) < 0 ? "lt1k"
                : uah.compareTo(props.bucketMedium()) < 0 ? "1k-10k"
                : uah.compareTo(props.bucketLarge()) < 0 ? "10k-50k" : "ge50k";
        return a + "|" + (knownRecipient ? "known" : "new");
    }

    public double estimate(String bucket) {
        double[] ab = posterior(bucket);
        return ab[0] / (ab[0] + ab[1]);
    }

    /** Апостеріорні параметри {α, β} кошика (апріорні, якщо спостережень ще не було); оновлює gauge p̂. */
    public double[] posterior(String bucket) {
        List<double[]> rows = jdbc.query("SELECT alpha, beta FROM saga_risk_stats WHERE bucket = ?",
                (rs, i) -> new double[]{rs.getDouble(1), rs.getDouble(2)}, bucket);
        double[] ab = rows.isEmpty() ? new double[]{props.priorAlpha(), props.priorBeta()} : rows.get(0);
        lastEstimate.put(bucket, ab[0] / (ab[0] + ab[1]));
        return ab;
    }

    /**
     * Оновлення лічильників кошика - після коміту транзакції кроку саги: рядок кошика спільний для всіх переказів кошика, і
     * транзакція пакетного слухача тримала б його блокування до кінця пачки. Після коміту - рівно один раз на зафіксований
     * крок; якщо транзакцію відкочено, спостереження не враховується. Поза транзакцією - одразу.
     *
     * @param failure true - x = 1 (відмова/перевірка антифроду або брак коштів), false - x = 0 (успіх)
     */
    public void observe(String bucket, boolean failure) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    update(bucket, failure);
                }
            });
        } else {
            update(bucket, failure);
        }
    }

    private void update(String bucket, boolean failure) {
        double x = failure ? 1 : 0;
        double a0 = props.priorAlpha();
        double b0 = props.priorBeta();
        double g = props.decay();
        jdbc.update("""
                INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES (?, ?, ?, 1, now())
                ON CONFLICT (bucket) DO UPDATE SET
                    alpha = ? + ? * (saga_risk_stats.alpha - ?) + ?,
                    beta = ? + ? * (saga_risk_stats.beta - ?) + ?,
                    observations = saga_risk_stats.observations + 1,
                    updated_at = now()
                """, bucket, a0 + x, b0 + 1 - x, a0, g, a0, x, b0, g, b0, 1 - x);
        estimate(bucket);
    }
}
