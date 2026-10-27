package ua.edu.transfer.fraud.dto;

import ua.edu.transfer.fraud.domain.CurrencyCode;
import ua.edu.transfer.fraud.domain.Decision;
import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.service.AssessmentView;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** A check for an operator: the decision, the score and what it is made of. */
public record FraudCheckResponse(
        UUID transferId,
        UUID initiatorId,
        UUID sourceAccountId,
        UUID destinationAccountId,
        Money amount,
        int score,
        Decision decision,
        List<Rule> rules,
        String reason,
        Instant checkedAt
) {
    public record Money(BigDecimal value, CurrencyCode currency) {
    }

    public record Rule(String code, int weight) {
    }

    public static FraudCheckResponse of(FraudCheck c) {
        return new FraudCheckResponse(c.getTransferId(), c.getInitiatorId(), c.getSourceAccountId(),
                c.getDestinationAccountId(), new Money(c.getAmount(), c.getCurrency()), c.getScore(), c.getDecision(),
                AssessmentView.hits(c.getRules()).stream().map(h -> new Rule(h.code(), h.weight())).toList(),
                AssessmentView.of(c).reason(), c.getCheckedAt());
    }
}
