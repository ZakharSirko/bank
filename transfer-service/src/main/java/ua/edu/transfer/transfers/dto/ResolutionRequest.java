package ua.edu.transfer.transfers.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import ua.edu.transfer.transfers.domain.TransferResolution;

/** Operator decision for a transfer in ACTION_REQUIRED; the comment is mandatory (audit). */
public record ResolutionRequest(
        @NotNull TransferResolution.Action action,
        @NotBlank @Size(max = 200) String comment
) {
}
