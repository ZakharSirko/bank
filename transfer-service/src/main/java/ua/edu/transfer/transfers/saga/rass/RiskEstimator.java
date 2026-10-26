package ua.edu.transfer.transfers.saga.rass;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import ua.edu.transfer.transfers.config.RassProperties;
import ua.edu.transfer.transfers.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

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
 * Лічильники - у таблиці saga_risk_stats (спільні для всіх інстансів).
 * <p>
 * <b>Пакетний запис.</b> Рядок кошика спільний для всіх його переказів: окремий UPSERT на кожен переказ шикував усі
 * завершення саг у чергу до одного рядка (замок тримається до кінця коміту з fsync WAL), і це обмежувало пропускну
 * здатність v3. Тому спостереження накопичуються в пам'яті й раз на saga.v3.stats-flush-ms записуються одним UPSERT на
 * кошик. Згортання точне: n послідовних оновлень дають
 * <pre>
 *   α_n = α0 + γⁿ·(α_0 − α0) + S_α,   S_α = Σ_{k=1..n} γ^{n−k}·x_k   (на кожне спостереження S_α ← γ·S_α + x)
 * </pre>
 * і так само β з (1 − x). Тож UPSERT з (n, S_α, S_β) дає те саме, що n окремих оновлень у тому самому порядку. Дві пачки
 * поспіль теж згортаються в одну: (n1, S1), потім (n2, S2) = (n1 + n2, γ^{n2}·S1 + S2).
 * <p>
 * Рішення читають модель у пам'яті: останній прочитаний стан рядка (оновлюється після кожного запису, тож видно й
 * внески інших інстансів) плюс пачка, що записується, плюс ще не записані локальні спостереження. Власні спостереження
 * інстансу видно одразу, чужі - із затримкою до одного інтервалу запису. Якщо БД недоступна, пачка повертається в
 * чергу. При падінні інстансу губляться спостереження останнього інтервалу: це впливає лише на оцінку ризику, гроші й
 * стан саг від неї не залежать.
 */
@Component
public class RiskEstimator {

    private static final Logger log = LoggerFactory.getLogger(RiskEstimator.class);
    private static final List<String> AMOUNT_BUCKETS = List.of("lt1k", "1k-10k", "10k-50k", "ge50k");
    private static final Duration SHUTDOWN_FLUSH_TIMEOUT = Duration.ofSeconds(5);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RassProperties props;
    private final Map<String, Double> lastEstimate = new ConcurrentHashMap<>();
    private final Map<String, BucketState> buckets = new ConcurrentHashMap<>();
    /** Записи йдуть по одному: у кожного кошика щонайбільше одна пачка «в дорозі». */
    private final ReentrantLock flushLock = new ReentrantLock();

    public RiskEstimator(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, RassProperties props,
                         MeterRegistry registry) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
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

    /** n згорнутих спостережень: S_α = Σ γ^{n−k}·x_k, S_β = Σ γ^{n−k}·(1 − x_k). */
    record Folded(long n, double sAlpha, double sBeta) {

        static final Folded EMPTY = new Folded(0, 0, 0);

        Folded add(boolean failure, double decay) {
            double x = failure ? 1 : 0;
            return new Folded(n + 1, decay * sAlpha + x, decay * sBeta + (1 - x));
        }

        /** Спершу ці спостереження, потім later. */
        Folded then(Folded later, double decay) {
            double k = Math.pow(decay, later.n);
            return new Folded(n + later.n, k * sAlpha + later.sAlpha, k * sBeta + later.sBeta);
        }

        /** Апостеріорні {α, β} після цих спостережень, починаючи зі стану ab. */
        double[] applyTo(double[] ab, double priorAlpha, double priorBeta, double decay) {
            double k = Math.pow(decay, n);
            return new double[]{priorAlpha + k * (ab[0] - priorAlpha) + sAlpha, priorBeta + k * (ab[1] - priorBeta) + sBeta};
        }
    }

    /** Стан кошика в пам'яті; поля змінюються лише під монітором цього об'єкта. */
    private static final class BucketState {
        double[] stored;                    // останній прочитаний рядок saga_risk_stats (null - ще не читали)
        Folded inFlight = Folded.EMPTY;     // пачка, що зараз записується
        Folded pending = Folded.EMPTY;      // ще не записані спостереження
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

    /** Апостеріорні параметри {α, β} кошика з урахуванням ще не записаних спостережень; оновлює gauge p̂. */
    public double[] posterior(String bucket) {
        BucketState s = state(bucket);
        double[] ab;
        synchronized (s) {
            if (s.stored == null) {
                s.stored = read(bucket);
            }
            ab = current(s);
        }
        lastEstimate.put(bucket, ab[0] / (ab[0] + ab[1]));
        return ab;
    }

    /**
     * Спостереження враховується після коміту транзакції кроку саги (рівно один раз на зафіксований крок; якщо транзакцію
     * відкочено - не враховується), поза транзакцією - одразу. Лише в пам'яті: потік споживача не чекає на БД.
     *
     * @param failure true - x = 1 (відмова/перевірка антифроду або брак коштів), false - x = 0 (успіх)
     */
    public void observe(String bucket, boolean failure) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    record(bucket, failure);
                }
            });
        } else {
            record(bucket, failure);
        }
    }

    private void record(String bucket, boolean failure) {
        BucketState s = state(bucket);
        synchronized (s) {
            s.pending = s.pending.add(failure, props.decay());
            if (s.stored != null) {
                double[] ab = current(s);
                lastEstimate.put(bucket, ab[0] / (ab[0] + ab[1]));
            }
        }
    }

    /**
     * Записує накопичені спостереження: один UPSERT на кошик в одній транзакції, кошики в сталому порядку (без
     * взаємоблокувань між інстансами), потім перечитує всі рядки - так у модель потрапляють і внески інших інстансів.
     */
    @Scheduled(fixedDelayString = "${saga.v3.stats-flush-ms:200}")
    public void flush() {
        flushLock.lock();
        try {
            Map<String, Folded> batch = new TreeMap<>();
            for (Map.Entry<String, BucketState> e : buckets.entrySet()) {
                BucketState s = e.getValue();
                synchronized (s) {
                    if (s.pending.n() > 0) {
                        if (s.stored == null) {
                            // стан до пачки: інакше читання з БД після її коміту врахувало б пачку двічі (і в рядку, і в дорозі)
                            try {
                                s.stored = read(e.getKey());
                            } catch (RuntimeException ex) {
                                continue;                       // БД недоступна: кошик лишається в черзі
                            }
                        }
                        s.inFlight = s.pending;
                        s.pending = Folded.EMPTY;
                        batch.put(e.getKey(), s.inFlight);
                    }
                }
            }
            if (!batch.isEmpty()) {
                try {
                    tx.executeWithoutResult(status -> batch.forEach(this::upsert));
                } catch (RuntimeException ex) {
                    log.warn("Risk stats not flushed ({} buckets), will retry: {}", batch.size(), ex.toString());
                    for (String bucket : batch.keySet()) {
                        BucketState s = buckets.get(bucket);
                        synchronized (s) {
                            s.pending = s.inFlight.then(s.pending, props.decay());   // назад у чергу, порядок збережено
                            s.inFlight = Folded.EMPTY;
                        }
                    }
                    return;
                }
            }
            refresh(batch);
        } finally {
            flushLock.unlock();
        }
    }

    private void refresh(Map<String, Folded> written) {
        Map<String, double[]> rows = new HashMap<>();
        try {
            jdbc.query("SELECT bucket, alpha, beta FROM saga_risk_stats",
                    rs -> { rows.put(rs.getString(1), new double[]{rs.getDouble(2), rs.getDouble(3)}); });
        } catch (RuntimeException ex) {
            // записано, але не перечитано: наступне читання кошика візьме рядок з БД (уже з цією пачкою)
            for (String bucket : written.keySet()) {
                BucketState s = buckets.get(bucket);
                synchronized (s) {
                    s.stored = null;
                    s.inFlight = Folded.EMPTY;
                }
            }
            return;
        }
        for (Map.Entry<String, BucketState> e : buckets.entrySet()) {
            BucketState s = e.getValue();
            synchronized (s) {
                s.stored = rows.getOrDefault(e.getKey(), priorParams());
                s.inFlight = Folded.EMPTY;
                double[] ab = current(s);
                lastEstimate.put(e.getKey(), ab[0] / (ab[0] + ab[1]));
            }
        }
    }

    private void upsert(String bucket, Folded f) {
        double a0 = props.priorAlpha();
        double b0 = props.priorBeta();
        double k = Math.pow(props.decay(), f.n());
        jdbc.update("""
                INSERT INTO saga_risk_stats (bucket, alpha, beta, observations, updated_at) VALUES (?, ?, ?, ?, now())
                ON CONFLICT (bucket) DO UPDATE SET
                    alpha = ? + ? * (saga_risk_stats.alpha - ?) + ?,
                    beta = ? + ? * (saga_risk_stats.beta - ?) + ?,
                    observations = saga_risk_stats.observations + ?,
                    updated_at = now()
                """, bucket, a0 + f.sAlpha(), b0 + f.sBeta(), f.n(),
                a0, k, a0, f.sAlpha(), b0, k, b0, f.sBeta(), f.n());
    }

    /**
     * Під час зупинки застосунку - записати те, що накопичилось, але не довше SHUTDOWN_FLUSH_TIMEOUT: якщо БД уже
     * недоступна, очікування з'єднання з пулу (до 30 с) не має затримувати зупинку. Не записане губиться (див. вище).
     */
    @PreDestroy
    void flushOnShutdown() {
        boolean pending = buckets.values().stream().anyMatch(s -> {
            synchronized (s) {
                return s.pending.n() > 0;
            }
        });
        if (!pending) {
            return;
        }
        Thread writer = new Thread(this::flush, "risk-stats-shutdown-flush");
        writer.setDaemon(true);
        writer.start();
        try {
            writer.join(SHUTDOWN_FLUSH_TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (writer.isAlive()) {
            log.warn("Risk stats not flushed within {} on shutdown", SHUTDOWN_FLUSH_TIMEOUT);
        }
    }

    /** Для тестів: забути стан у пам'яті (не записані спостереження відкидаються), наступне читання - з БД. */
    public void reset() {
        flushLock.lock();
        try {
            buckets.clear();
        } finally {
            flushLock.unlock();
        }
    }

    private BucketState state(String bucket) {
        return buckets.computeIfAbsent(bucket, b -> new BucketState());
    }

    /** stored, потім пачка в дорозі, потім не записані; викликати під монітором s. */
    private double[] current(BucketState s) {
        return s.inFlight.then(s.pending, props.decay())
                .applyTo(s.stored, props.priorAlpha(), props.priorBeta(), props.decay());
    }

    private double[] read(String bucket) {
        List<double[]> rows = jdbc.query("SELECT alpha, beta FROM saga_risk_stats WHERE bucket = ?",
                (rs, i) -> new double[]{rs.getDouble(1), rs.getDouble(2)}, bucket);
        return rows.isEmpty() ? priorParams() : rows.get(0);
    }

    private double[] priorParams() {
        return new double[]{props.priorAlpha(), props.priorBeta()};
    }
}
