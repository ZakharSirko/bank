package ua.edu.transfer.account.saga;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Контракт transaction.events: одна проводка ledger = одна подія для read-моделі історії.
 * Формат збігається з IngestTransactionRequest transaction-service. eventId детермінований
 * (переказ + рахунок + напрямок), тож повтор події не створить другого запису в історії.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TransactionBookedEvent(
        UUID eventId,
        UUID transferId,
        UUID accountId,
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
