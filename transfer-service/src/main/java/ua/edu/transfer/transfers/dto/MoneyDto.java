package ua.edu.transfer.transfers.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import ua.edu.transfer.transfers.domain.CurrencyCode;

import java.math.BigDecimal;

public record MoneyDto(
        @Schema(example = "1000.00")
        @NotNull @DecimalMin(value = "0", inclusive = false) @Digits(integer = 15, fraction = 4) BigDecimal value,
        @Schema(example = "UAH")
        @NotNull CurrencyCode currency
) {
}
