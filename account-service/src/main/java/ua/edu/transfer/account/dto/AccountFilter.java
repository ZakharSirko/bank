package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.util.UUID;


public record AccountFilter(
        UUID ownerId,
        AccountStatus status,
        CurrencyCode currency,
        BigDecimal minBalance,
        BigDecimal maxBalance
) {
}
