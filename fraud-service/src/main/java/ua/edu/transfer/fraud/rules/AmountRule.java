package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Ліміт суми. Велика сума - ручна перевірка (вага ~ порогу review), дуже велика - відмова (вага = поріг reject).
 * Спрацьовує лише одне з двох: дуже велика сума включає велику.
 */
@Component
@Order(1) // порядок правил = порядок кодів у причині рішення
public class AmountRule implements FraudRule {

    static final String LARGE = "LARGE_AMOUNT";
    static final String VERY_LARGE = "VERY_LARGE_AMOUNT";

    private final FraudProperties.Amount props;

    public AmountRule(FraudProperties properties) {
        this.props = properties.rules().amount();
    }

    @Override
    public List<RuleHit> evaluate(CheckContext c) {
        BigDecimal veryLarge = props.veryLarge().get(c.currency());
        if (veryLarge != null && c.amount().compareTo(veryLarge) >= 0) {
            return List.of(new RuleHit(VERY_LARGE, props.veryLargeWeight(),
                    "amount " + c.amount().stripTrailingZeros().toPlainString() + " >= " + veryLarge + " " + c.currency()));
        }
        BigDecimal large = props.large().get(c.currency());
        if (large != null && c.amount().compareTo(large) >= 0) {
            return List.of(new RuleHit(LARGE, props.largeWeight(),
                    "amount " + c.amount().stripTrailingZeros().toPlainString() + " >= " + large + " " + c.currency()));
        }
        return List.of();
    }
}
