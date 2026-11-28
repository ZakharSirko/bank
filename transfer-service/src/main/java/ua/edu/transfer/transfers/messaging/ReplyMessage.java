package ua.edu.transfer.transfers.messaging;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

/** Participant reply contract (fraud.events, account.replies). Unknown fields are ignored. */
public record ReplyMessage(
        @NotNull UUID eventId,
        @NotBlank String eventType,
        @NotNull UUID transferId,
        String reason,
        // the commandId this reply answers (absent in notices and in replies of older participant versions)
        UUID causationId
) {
}
