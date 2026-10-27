package ua.edu.transfer.account.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.*;
import ua.edu.transfer.account.domain.CurrencyCode;

import java.math.BigDecimal;
import java.util.UUID;

@Schema(description = "Account opening request")
public record CreateAccountRequest(
        @Schema(description = "Owner ID", example = "3f2b8c1e-5a77-4f0e-9d1c-2b6a1e0f4a10")
        @NotNull UUID ownerId,

        @Schema(example = "UAH")
        @NotNull CurrencyCode currency,

        @Schema(description = "Display account name", example = "Main account")
        @NotBlank @Size(max = 100) String name,

        @Schema(description = "Daily limit (optional)", example = "50000.00")
        @Positive @Digits(integer = 15, fraction = 2) BigDecimal dailyLimit
) {
}
