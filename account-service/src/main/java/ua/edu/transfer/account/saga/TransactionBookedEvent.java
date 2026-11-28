package ua.edu.transfer.account.saga;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Contract of transaction.events: one ledger booking = one event for the history read model, in the format of
 * transaction-service's IngestTransactionRequest. eventId is deterministic (transfer + account + direction), so a
 * redelivered event creates no second history row. ownerId (account owner) is what transaction-service checks client
 * access against.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TransactionBookedEvent(
        UUID eventId,
        UUID transferId,
        UUID accountId,
        UUID ownerId,
        String direction,
        Money amount,
        Counterparty counterparty,
        String category,
        List<String> tags,
        Instant bookedAt
) {
    public record Money(BigDecimal value, String currency) {
    }

    public record Counterparty(String name, String iban, String bank) {
    }
}
