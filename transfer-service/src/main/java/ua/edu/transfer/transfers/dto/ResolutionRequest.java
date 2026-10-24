package ua.edu.transfer.transfers.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import ua.edu.transfer.transfers.domain.TransferResolution;

/** Рішення оператора для переказу в ACTION_REQUIRED; коментар обов'язковий (аудит). */
public record ResolutionRequest(
        @NotNull TransferResolution.Action action,
        @NotBlank @Size(max = 200) String comment
) {
}
