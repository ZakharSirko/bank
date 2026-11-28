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

    public static TransactionRecord toRecord(IngestTransactionRequest request) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS); // Mongo stores milliseconds
        Instant booked = request.bookedAt() == null ? now : request.bookedAt().truncatedTo(ChronoUnit.MILLIS);
        return new TransactionRecord(
                new ObjectId().toHexString(),
                request.eventId(), request.transferId(), request.accountId(), request.direction(), toMoney(request.amount()),
                request.counterparty() == null ? null
                        : new Counterparty(request.counterparty().name(), request.counterparty().iban(), request.counterparty().bank()),
                request.fee() == null ? null : toMoney(request.fee()), request.category(),
                request.tags() == null ? List.of() : List.copyOf(request.tags()),
                booked, now, TransactionStatus.COMPLETED, request.ownerId());
    }

    public static TransactionResponse toResponse(TransactionRecord transaction) {
        return new TransactionResponse(
                transaction.id(), transaction.eventId(), transaction.transferId(), transaction.accountId(), transaction.direction(),
                toDto(transaction.amount()), transaction.counterparty() == null ? null
                        : new CounterpartyDto(transaction.counterparty().name(), transaction.counterparty().iban(),
                                transaction.counterparty().bank()),
                transaction.fee() == null ? null : toDto(transaction.fee()),
                transaction.category(), transaction.tags(), transaction.bookedAt(), transaction.recordedAt(),
                        transaction.status(), transaction.ownerId());
    }

    private static Money toMoney(MoneyDto money) {
        return new Money(money.value().setScale(MONEY_SCALE), money.currency());
    }

    private static MoneyDto toDto(Money money) {
        return new MoneyDto(money.value(), money.currency());
    }

    public static BigDecimal scale(BigDecimal value) {
        return value.setScale(MONEY_SCALE, java.math.RoundingMode.HALF_UP);
    }
}
