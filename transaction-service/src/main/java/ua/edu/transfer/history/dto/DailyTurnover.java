package ua.edu.transfer.history.dto;

import java.math.BigDecimal;

public record DailyTurnover(String date, BigDecimal debit, BigDecimal credit, long count) {
}
