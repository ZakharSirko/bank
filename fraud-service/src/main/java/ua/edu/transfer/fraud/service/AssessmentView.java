package ua.edu.transfer.fraud.service;

import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.rules.Assessment;
import ua.edu.transfer.fraud.rules.RuleHit;

import java.util.Arrays;
import java.util.List;

/** Відновлює Assessment зі збереженої перевірки ("LARGE_AMOUNT:60,NEW_RECIPIENT:30"). */
public final class AssessmentView {

    private AssessmentView() {
    }

    public static Assessment of(FraudCheck check) {
        return new Assessment(check.getScore(), check.getDecision(), hits(check.getRules()));
    }

    public static List<RuleHit> hits(String rules) {
        if (rules == null || rules.isBlank()) {
            return List.of();
        }
        return Arrays.stream(rules.split(","))
                .map(pair -> pair.split(":"))
                .map(p -> new RuleHit(p[0], p.length > 1 ? Integer.parseInt(p[1]) : 0, null))
                .toList();
    }
}
