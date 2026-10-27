package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.List;

/**
 * Night time (bank's local time) for notable amounts: an extra risk signal that never blocks on its own. The interval may
 * cross midnight (e.g. 23:00-06:00).
 */
@Component
@Order(5) // rule order = order of the codes in the decision reason
public class NightTimeRule implements FraudRule {

    static final String NIGHT = "NIGHT_TIME";

    private final FraudProperties.Night props;

    public NightTimeRule(FraudProperties properties) {
        this.props = properties.rules().night();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext context) {
        BigDecimal threshold = props.threshold().get(context.currency());
        if (!props.enabled() || threshold == null || context.amount().compareTo(threshold) < 0) {
            return List.of();
        }
        LocalTime local = context.checkedAt().atZone(props.zone()).toLocalTime();
        boolean night = props.from().isBefore(props.to())
                ? !local.isBefore(props.from()) && local.isBefore(props.to())
                : !local.isBefore(props.from()) || local.isBefore(props.to());
        return night
                ? List.of(new RuleHit(NIGHT, props.weight(), "transfer at " + local.withNano(0) + " " + props.zone()))
                : List.of();
    }
}
