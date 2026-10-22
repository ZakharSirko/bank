package ua.edu.transfer.history.dto;

import java.math.BigDecimal;

public record CounterpartyTotal(String iban, String name, BigDecimal total, long count) {
}
