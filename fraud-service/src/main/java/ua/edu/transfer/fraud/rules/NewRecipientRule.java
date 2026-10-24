package ua.edu.transfer.fraud.rules;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;

/**
 * Новий отримувач: перший помітний переказ на рахунок, якому ініціатор ще жодного разу успішно не переказував
 * (класична схема шахрайства "переказ на новий рахунок"). Сам по собі дає вагу нижче порогу review,
 * у поєднанні з іншими ознаками - переводить на ручну перевірку.
 */
@Component
@Order(3) // порядок правил = порядок кодів у причині рішення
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
