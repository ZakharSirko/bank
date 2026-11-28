package ua.edu.transfer.fraud.rules;

import ua.edu.transfer.fraud.domain.CurrencyCode;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Everything the rules need, gathered up front: rules are pure functions without database access, easy to test and to
 * explain.
 *
 * @param recentCount   transfers of this initiator in the sliding window (excluding the current one)
 * @param recentAmount  their sum in the same currency
 * @param recipientKnown the initiator has transferred to this recipient successfully before
 */
public record CheckContext(
        UUID transferId,
        UUID initiatorKey,
        UUID sourceAccountId,
        UUID destinationAccountId,
        BigDecimal amount,
        CurrencyCode currency,
        Instant checkedAt,
        long recentCount,
        BigDecimal recentAmount,
        boolean recipientKnown,
        boolean sourceBlocked,
        boolean destinationBlocked
) {
}
