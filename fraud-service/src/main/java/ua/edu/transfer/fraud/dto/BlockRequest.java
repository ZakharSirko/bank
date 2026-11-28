package ua.edu.transfer.fraud.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record BlockRequest(@NotNull UUID accountId, @NotBlank @Size(max = 200) String reason) {
}
