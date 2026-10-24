package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalTime;
import java.util.List;

/**
 * Нічний час (за місцевим часом банку) для помітних сум: додаткова ознака ризику, сама по собі не блокує.
 * Інтервал може переходити через північ (напр. 23:00-06:00).
 */
@Component
@Order(5) // порядок правил = порядок кодів у причині рішення
public class NightTimeRule implements FraudRule {

    static final String NIGHT = "NIGHT_TIME";

    private final FraudProperties.Night props;

    public NightTimeRule(FraudProperties properties) {
        this.props = properties.rules().night();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext c) {
        BigDecimal threshold = props.threshold().get(c.currency());
        if (!props.enabled() || threshold == null || c.amount().compareTo(threshold) < 0) {
            return List.of();
        }
        LocalTime local = c.checkedAt().atZone(props.zone()).toLocalTime();
        boolean night = props.from().isBefore(props.to())
                ? !local.isBefore(props.from()) && local.isBefore(props.to())
                : !local.isBefore(props.from()) || local.isBefore(props.to());
        return night
                ? List.of(new RuleHit(NIGHT, props.weight(), "transfer at " + local.withNano(0) + " " + props.zone()))
                : List.of();
    }
}
