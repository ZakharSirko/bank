package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Amount limit. A large amount means manual review (weight close to the review threshold), a very large one a refusal
 * (weight = reject threshold). Only one of the two fires: very large includes large.
 */
@Component
@Order(1) // rule order = order of the codes in the decision reason
public class AmountRule implements FraudRule {

    static final String LARGE = "LARGE_AMOUNT";
    static final String VERY_LARGE = "VERY_LARGE_AMOUNT";

    private final FraudProperties.Amount props;

    public AmountRule(FraudProperties properties) {
        this.props = properties.rules().amount();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext context) {
        BigDecimal veryLarge = props.veryLarge().get(context.currency());
        if (veryLarge != null && context.amount().compareTo(veryLarge) >= 0) {
            return List.of(new RuleHit(VERY_LARGE, props.veryLargeWeight(),
                    "amount " + context.amount().stripTrailingZeros().toPlainString() + " >= " + veryLarge + " " + context.currency()));
        }
        BigDecimal large = props.large().get(context.currency());
        if (large != null && context.amount().compareTo(large) >= 0) {
            return List.of(new RuleHit(LARGE, props.largeWeight(),
                    "amount " + context.amount().stripTrailingZeros().toPlainString() + " >= " + large + " " + context.currency()));
        }
        return List.of();
    }
}
