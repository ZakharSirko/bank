package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * New recipient: the first notable transfer to an account the initiator has never transferred to successfully (the classic
 * "transfer to a new account" fraud pattern). On its own its weight stays below the review threshold; combined with
 * other signals it leads to manual review.
 */
@Component
@Order(3) // rule order = order of the codes in the decision reason
public class NewRecipientRule implements FraudRule {

    static final String NEW_RECIPIENT = "NEW_RECIPIENT";

    private final FraudProperties.NewRecipient props;

    public NewRecipientRule(FraudProperties properties) {
        this.props = properties.rules().newRecipient();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext c) {
        BigDecimal threshold = props.threshold().get(c.currency());
        if (c.recipientKnown() || threshold == null || c.amount().compareTo(threshold) < 0) {
            return List.of();
        }
        return List.of(new RuleHit(NEW_RECIPIENT, props.weight(),
                "first transfer to " + c.destinationAccountId() + " above " + threshold + " " + c.currency()));
    }
}
