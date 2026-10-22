package ua.edu.transfer.history.dto;

import java.math.BigDecimal;

public record CategoryTotal(String category, BigDecimal total, long count) {
}
