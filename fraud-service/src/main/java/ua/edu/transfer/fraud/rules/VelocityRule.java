package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Velocity: many transfers, or a large total, from one initiator within the sliding window (10 min by default), the
 * typical sign of a taken-over account drained by a series of small transfers. The current transfer counts too: with
 * maxCount = 10 the eleventh transfer in the window fires.
 */
@Component
@Order(2) // rule order = order of the codes in the decision reason
public class VelocityRule implements FraudRule {

    static final String FREQUENCY = "HIGH_FREQUENCY";
    static final String VOLUME = "HIGH_VOLUME";

    private final FraudProperties.Velocity props;

    public VelocityRule(FraudProperties properties) {
        this.props = properties.rules().velocity();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext context) {
        List<RuleHit> hits = new ArrayList<>();
        long count = context.recentCount() + 1;
        if (count > props.maxCount()) {
            hits.add(new RuleHit(FREQUENCY, props.countWeight(),
                    count + " transfers in " + props.window().toMinutes() + " min (max " + props.maxCount() + ")"));
        }
        BigDecimal limit = props.maxAmount().get(context.currency());
        BigDecimal total = context.recentAmount().add(context.amount());
        if (limit != null && total.compareTo(limit) > 0) {
            hits.add(new RuleHit(VOLUME, props.amountWeight(),
                    total.stripTrailingZeros().toPlainString() + " " + context.currency() + " in "
                            + props.window().toMinutes() + " min (max " + limit + ")"));
        }
        return hits;
    }
}
