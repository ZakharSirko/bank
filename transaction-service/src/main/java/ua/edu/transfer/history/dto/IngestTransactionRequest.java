package ua.edu.transfer.history.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionCategory;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Schema(description = "\n" + "An event for the history books.")
public record IngestTransactionRequest(
        @NotNull UUID eventId,
        @NotNull UUID transferId,
        @NotNull UUID accountId,
        @NotNull Direction direction,
        @NotNull @Valid MoneyDto amount,
        @Valid CounterpartyDto counterparty,
        @Valid MoneyDto fee,
        @NotNull TransactionCategory category,
        @Size(max = 10) List<@NotBlank @Size(max = 30) String> tags,
        @Schema(description = "\n" + "Event time at the source. If not specified, set current time.")
        Instant bookedAt,
        @Schema(description = "Account owner (user id from the identity provider). Clients see only records they own.")
        UUID ownerId
) {
}
