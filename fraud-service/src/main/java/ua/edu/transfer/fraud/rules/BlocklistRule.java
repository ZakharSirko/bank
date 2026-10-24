package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.List;

/** Чорний список: рахунок-відправник або отримувач заблокований адміністратором -> відмова. */
@Component
@Order(4) // порядок правил = порядок кодів у причині рішення
public class BlocklistRule implements FraudRule {

    static final String BLOCKLISTED = "BLOCKLISTED_ACCOUNT";

    private final FraudProperties.Blocklist props;

    public BlocklistRule(FraudProperties properties) {
        this.props = properties.rules().blocklist();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext c) {
        if (c.sourceBlocked()) {
            return List.of(new RuleHit(BLOCKLISTED, props.weight(), "source account " + c.sourceAccountId() + " is blocklisted"));
        }
        if (c.destinationBlocked()) {
            return List.of(new RuleHit(BLOCKLISTED, props.weight(),
                    "destination account " + c.destinationAccountId() + " is blocklisted"));
        }
        return List.of();
    }
}
