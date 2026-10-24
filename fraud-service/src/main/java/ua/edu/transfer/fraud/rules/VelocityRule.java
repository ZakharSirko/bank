package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Частота: багато переказів або велика сумарна сума від одного ініціатора за ковзне вікно (типово 10 хв) -
 * характерна ознака захопленого акаунта, коли кошти виводять серією дрібних переказів.
 * Поточний переказ теж рахується: з maxCount = 10 одинадцятий переказ у вікні вже спрацьовує.
 */
@Component
@Order(2) // порядок правил = порядок кодів у причині рішення
public class VelocityRule implements FraudRule {

    static final String FREQUENCY = "HIGH_FREQUENCY";
    static final String VOLUME = "HIGH_VOLUME";

    private final FraudProperties.Velocity props;

    public VelocityRule(FraudProperties properties) {
        this.props = properties.rules().velocity();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext c) {
        List<RuleHit> hits = new ArrayList<>();
        long count = c.recentCount() + 1;
        if (count > props.maxCount()) {
            hits.add(new RuleHit(FREQUENCY, props.countWeight(),
                    count + " transfers in " + props.window().toMinutes() + " min (max " + props.maxCount() + ")"));
        }
        BigDecimal limit = props.maxAmount().get(c.currency());
        BigDecimal total = c.recentAmount().add(c.amount());
        if (limit != null && total.compareTo(limit) > 0) {
            hits.add(new RuleHit(VOLUME, props.amountWeight(),
                    total.stripTrailingZeros().toPlainString() + " " + c.currency() + " in "
                            + props.window().toMinutes() + " min (max " + limit + ")"));
        }
        return hits;
    }
}
