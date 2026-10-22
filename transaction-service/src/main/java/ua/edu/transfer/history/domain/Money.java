package ua.edu.transfer.history.domain;

import java.math.BigDecimal;

public record Money(BigDecimal value, String currency) {
}
