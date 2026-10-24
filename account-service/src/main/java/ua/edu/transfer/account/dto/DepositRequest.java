package ua.edu.transfer.account.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;

public record DepositRequest(
        @NotNull @DecimalMin(value = "0.00", inclusive = false) @Digits(integer = 15, fraction = 2) BigDecimal amount,
        @NotNull CurrencyCode currency,
        @Size(max = 200) String comment) {
}
