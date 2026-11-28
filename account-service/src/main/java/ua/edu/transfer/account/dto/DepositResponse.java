package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.domain.Deposit;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record DepositResponse(UUID id, UUID accountId, BigDecimal amount, CurrencyCode currency, String comment,
                              UUID createdBy, Instant createdAt) {

    public static DepositResponse of(Deposit deposit) {
        return new DepositResponse(deposit.getId(), deposit.getAccountId(), deposit.getAmount(), deposit.getCurrency(),
                deposit.getComment(), deposit.getCreatedBy(), deposit.getCreatedAt());
    }
}
