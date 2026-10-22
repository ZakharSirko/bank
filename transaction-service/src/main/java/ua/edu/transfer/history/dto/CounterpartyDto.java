package ua.edu.transfer.history.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CounterpartyDto(
        @NotBlank @Size(max = 100) String name,
        @NotBlank @Size(max = 34) String iban,
        @Size(max = 100) String bank
) {
}
