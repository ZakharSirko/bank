package ua.edu.transfer.history.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.*;

import java.math.BigDecimal;

public record MoneyDto(
        @Schema(example = "1000.0000")
        @NotNull @DecimalMin("0") @Digits(integer = 15, fraction = 4) BigDecimal value,
        @Schema(example = "UAH")
        @NotNull @Pattern(regexp = "[A-Z]{3}", message = "must be a 3-letter ISO currency code") String currency
) {
}
