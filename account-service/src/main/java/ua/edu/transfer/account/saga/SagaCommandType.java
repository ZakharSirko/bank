package ua.edu.transfer.account.saga;

import java.util.Arrays;
import java.util.Optional;

/** Команди, які Account Service виконує в сазі переказу (назви як у SagaCommand transfer-service). */
public enum SagaCommandType {
    RESERVE_FUNDS("ReserveFunds"),
    CREDIT_BENEFICIARY("CreditBeneficiary"),
    CONFIRM_DEBIT("ConfirmDebit"),
    RELEASE_FUNDS("ReleaseFunds"),
    // v3: зарахування отримувачу і списання з резерву відправника однією локальною транзакцією
    SETTLE_TRANSFER("SettleTransfer");

    private final String wireName;

    SagaCommandType(String wireName) {
        this.wireName = wireName;
    }

    public static Optional<SagaCommandType> fromWire(String wireName) {
        return Arrays.stream(values()).filter(t -> t.wireName.equals(wireName)).findFirst();
    }
}
