package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.domain.Deposit;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record DepositResponse(UUID id, UUID accountId, BigDecimal amount, CurrencyCode currency, String comment,
                              UUID createdBy, Instant createdAt) {

    public static DepositResponse of(Deposit d) {
        return new DepositResponse(d.getId(), d.getAccountId(), d.getAmount(), d.getCurrency(), d.getComment(),
                d.getCreatedBy(), d.getCreatedAt());
    }
}
