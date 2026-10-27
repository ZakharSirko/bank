package ua.edu.transfer.fraud.rules;

import java.util.List;

/** One fraud rule. Returns its hits (usually 0 or 1; the velocity rule up to two). */
public interface FraudRule {

    List<RuleHit> evaluate(CheckContext context);
}
