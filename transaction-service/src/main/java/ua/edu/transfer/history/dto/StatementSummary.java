package ua.edu.transfer.history.dto;

import java.math.BigDecimal;
import java.util.List;

/**Summary of the statement calculated by ONE query from $facet. */
public record StatementSummary(
        BigDecimal totalDebit,
        BigDecimal totalCredit,
        long count,
        List<CategoryTotal> spendingByCategory,
        List<TransactionResponse> largestOperations
) {
}
