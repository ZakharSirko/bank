package ua.edu.transfer.history.dto;

import org.bson.types.ObjectId;
import ua.edu.transfer.history.domain.Counterparty;
import ua.edu.transfer.history.domain.Money;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.domain.TransactionStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

public final class TransactionMapper {

    private static final int MONEY_SCALE = 4;

    private TransactionMapper() {
    }

    public static TransactionRecord toRecord(IngestTransactionRequest r) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS); // Mongo зберігає мілісекунди
        Instant booked = r.bookedAt() == null ? now : r.bookedAt().truncatedTo(ChronoUnit.MILLIS);
        return new TransactionRecord(
                new ObjectId().toHexString(),
                r.eventId(), r.transferId(), r.accountId(), r.direction(),
                toMoney(r.amount()),
                r.counterparty() == null ? null
                        : new Counterparty(r.counterparty().name(), r.counterparty().iban(), r.counterparty().bank()),
                r.fee() == null ? null : toMoney(r.fee()),
                r.category(),
                r.tags() == null ? List.of() : List.copyOf(r.tags()),
                booked, now, TransactionStatus.COMPLETED, r.ownerId());
    }

    public static TransactionResponse toResponse(TransactionRecord t) {
        return new TransactionResponse(
                t.id(), t.eventId(), t.transferId(), t.accountId(), t.direction(),
                toDto(t.amount()),
                t.counterparty() == null ? null
                        : new CounterpartyDto(t.counterparty().name(), t.counterparty().iban(), t.counterparty().bank()),
                t.fee() == null ? null : toDto(t.fee()),
                t.category(), t.tags(), t.bookedAt(), t.recordedAt(), t.status(), t.ownerId());
    }

    private static Money toMoney(MoneyDto d) {
        return new Money(d.value().setScale(MONEY_SCALE), d.currency());
    }

    private static MoneyDto toDto(Money m) {
        return new MoneyDto(m.value(), m.currency());
    }

    public static BigDecimal scale(BigDecimal v) {
        return v.setScale(MONEY_SCALE, java.math.RoundingMode.HALF_UP);
    }
}
