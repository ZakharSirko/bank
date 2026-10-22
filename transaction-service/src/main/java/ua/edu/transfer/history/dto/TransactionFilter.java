package ua.edu.transfer.history.dto;

import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionCategory;

import java.math.BigDecimal;
import java.time.Instant;

public record TransactionFilter(
        Instant from,
        Instant to,
        Direction direction,
        TransactionCategory category,
        String currency,
        BigDecimal minAmount,
        BigDecimal maxAmount
) {
}
