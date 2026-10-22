package ua.edu.transfer.transfers.messaging;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

/** Контракт відповіді учасника (fraud.events, account.replies). Невідомі поля ігноруються. */
public record ReplyMessage(
        @NotNull UUID eventId,
        @NotBlank String eventType,
        @NotNull UUID transferId,
        String reason
) {
}
