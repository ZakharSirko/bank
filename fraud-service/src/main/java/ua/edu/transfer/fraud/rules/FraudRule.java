package ua.edu.transfer.fraud.rules;

import java.util.List;

/** Одне правило антифроду. Повертає спрацювання (зазвичай 0 або 1, правило частоти - до двох). */
public interface FraudRule {

    List<RuleHit> evaluate(CheckContext context);
}
