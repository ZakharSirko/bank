package ua.edu.transfer.account.saga;

import java.util.Arrays;
import java.util.Optional;

/** Commands account-service executes in the transfer saga (names as in transfer-service's SagaCommand). */
public enum SagaCommandType {
    RESERVE_FUNDS("ReserveFunds"),
    CREDIT_BENEFICIARY("CreditBeneficiary"),
    CONFIRM_DEBIT("ConfirmDebit"),
    RELEASE_FUNDS("ReleaseFunds"),
    // v3: credit the beneficiary and debit the sender's reservation in one local transaction
    SETTLE_TRANSFER("SettleTransfer");

    private final String wireName;

    SagaCommandType(String wireName) {
        this.wireName = wireName;
    }

    public static Optional<SagaCommandType> fromWire(String wireName) {
        return Arrays.stream(values()).filter(type -> type.wireName.equals(wireName)).findFirst();
    }
}
