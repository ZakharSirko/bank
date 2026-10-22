package ua.edu.transfer.transfers.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

@Schema(description = "З\n" + "Transfer request. Mandatory `Idempotency-Key` header (up to 100 characters).")
public record CreateTransferRequest(
        @NotNull UUID sourceAccountId,
        @NotNull UUID destinationAccountId,
        @NotNull @Valid MoneyDto amount,
        @Size(max = 140) String description
) {
}
