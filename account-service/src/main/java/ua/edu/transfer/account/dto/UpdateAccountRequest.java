package ua.edu.transfer.account.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.*;

import java.math.BigDecimal;

@Schema(description = "Повна заміна змінюваних полів рахунку (PUT). Якщо dailyLimit не вказано, ліміт знімається.")
public record UpdateAccountRequest(
        @NotBlank @Size(max = 100) String name,
        @Positive @Digits(integer = 15, fraction = 2) BigDecimal dailyLimit
) {
}
