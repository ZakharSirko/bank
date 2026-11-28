package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

/** Blocklist: the source or destination account was blocked by an admin -> refusal. */
@Component
@Order(4) // rule order = order of the codes in the decision reason
public class BlocklistRule implements FraudRule {

    static final String BLOCKLISTED = "BLOCKLISTED_ACCOUNT";

    private final FraudProperties.Blocklist props;

    public BlocklistRule(FraudProperties properties) {
        this.props = properties.rules().blocklist();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext context) {
        if (context.sourceBlocked()) {
            return List.of(new RuleHit(BLOCKLISTED, props.weight(), "source account " + context.sourceAccountId() + " is blocklisted"));
        }
        if (context.destinationBlocked()) {
            return List.of(new RuleHit(BLOCKLISTED, props.weight(),
                    "destination account " + context.destinationAccountId() + " is blocklisted"));
        }
        return List.of();
    }
}
