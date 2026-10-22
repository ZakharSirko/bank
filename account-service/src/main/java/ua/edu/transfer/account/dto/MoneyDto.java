package ua.edu.transfer.account.dto;

import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;

public record MoneyDto(BigDecimal amount, CurrencyCode currency) {
}
