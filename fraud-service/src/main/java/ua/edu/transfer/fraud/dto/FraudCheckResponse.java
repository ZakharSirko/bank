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

    public static FraudCheckResponse of(FraudCheck check) {
        return new FraudCheckResponse(check.getTransferId(), check.getInitiatorId(), check.getSourceAccountId(),
                check.getDestinationAccountId(), new Money(check.getAmount(), check.getCurrency()), check.getScore(), check.getDecision(),
                AssessmentView.hits(check.getRules()).stream().map(hit -> new Rule(hit.code(), hit.weight())).toList(),
                AssessmentView.of(check).reason(), check.getCheckedAt());
    }
}
