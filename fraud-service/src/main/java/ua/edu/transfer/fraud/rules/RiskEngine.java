package ua.edu.transfer.fraud.rules;

import org.springframework.stereotype.Component;
import ua.edu.transfer.fraud.domain.Decision;

import java.util.List;

/**
 * Агрегація: score = сума ваг усіх правил, що спрацювали; рішення за порогами (fraud.score.review / reject).
 * Адитивна модель прозора для оператора (видно, з чого склався score) і легко налаштовується без коду.
 */
@Component
public class RiskEngine {

    private final List<FraudRule> rules;
    private final FraudProperties.Score thresholds;

    public RiskEngine(List<FraudRule> rules, FraudProperties properties) {
        this.rules = rules;
        this.thresholds = properties.score();
    }

    public Assessment assess(CheckContext context) {
        List<RuleHit> hits = rules.stream().flatMap(rule -> rule.evaluate(context).stream()).toList();
        int score = hits.stream().mapToInt(RuleHit::weight).sum();
        Decision decision = score >= thresholds.reject() ? Decision.REJECT
                : score >= thresholds.review() ? Decision.REVIEW
                : Decision.APPROVE;
        return new Assessment(score, decision, hits);
    }
}
