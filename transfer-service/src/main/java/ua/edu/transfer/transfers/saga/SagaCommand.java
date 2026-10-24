package ua.edu.transfer.transfers.saga;

import ua.edu.transfer.transfers.domain.TransferStatus;

import java.util.Optional;

/** Команда, яку оркестратор відправляє учаснику. Для кожного стану очікування рівно одна. */
public enum SagaCommand {
    CHECK_FRAUD("CheckFraud"),
    RESERVE_FUNDS("ReserveFunds"),
    CREDIT_BENEFICIARY("CreditBeneficiary"),
    CONFIRM_DEBIT("ConfirmDebit"),
    RELEASE_FUNDS("ReleaseFunds"),
    // v3: зарахування отримувачу і списання з резерву відправника однією локальною транзакцією account-service
    SETTLE_TRANSFER("SettleTransfer");

    private final String wireName;

    SagaCommand(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }

    public static Optional<SagaCommand> forStatus(TransferStatus status) {
        SagaCommand command = switch (status) {
            case FRAUD_CHECK -> CHECK_FRAUD;
            case RESERVING -> RESERVE_FUNDS;
            case CREDITING -> CREDIT_BENEFICIARY;
            case COMPLETING -> CONFIRM_DEBIT;
            case COMPENSATING -> RELEASE_FUNDS;
            case SETTLING -> SETTLE_TRANSFER;
            default -> null;
        };
        return Optional.ofNullable(command);
    }
}
