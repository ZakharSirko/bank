package ua.edu.transfer.transfers.dto;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record ReviewRequest(
        @NotNull ReviewDecision decision,
        @Size(max = 100) String comment
) {
}
