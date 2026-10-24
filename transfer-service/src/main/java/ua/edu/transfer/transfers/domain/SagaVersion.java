package ua.edu.transfer.transfers.domain;

/**
 * Версія саги переказу (вибирається ендпоінтом створення; зберігається в переказі).
 * <ul>
 *   <li>{@link #ORCHESTRATION} - v1, POST /api/v1/transfers: оркестратор (transfer-service) послідовно надсилає команди
 *       CheckFraud -> ReserveFunds -> CreditBeneficiary -> ConfirmDebit і керує таймаутами та компенсаціями.</li>
 *   <li>{@link #CHOREOGRAPHY} - v2, POST /api/v2/transfers: координатора немає; учасники реагують на події один одного
 *       в топіку transfer.choreography, transfer-service лише будує статус із подій (read-model).</li>
 *   <li>{@link #PARALLEL} - v3, POST /api/v3/transfers: оркестратор надсилає CheckFraud і ReserveFunds одночасно
 *       (спекулятивний резерв), а зарахування і списання виконує одна команда SettleTransfer (атомарний розрахунок).</li>
 * </ul>
 */
public enum SagaVersion {
    ORCHESTRATION("v1"),
    CHOREOGRAPHY("v2"),
    PARALLEL("v3");

    private final String api;

    SagaVersion(String api) {
        this.api = api;
    }

    /** Мітка для метрик і відповідей API: v1, v2, v3. */
    public String api() {
        return api;
    }
}
