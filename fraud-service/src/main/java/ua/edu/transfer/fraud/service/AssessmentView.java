package ua.edu.transfer.fraud.service;

import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.rules.Assessment;
import ua.edu.transfer.fraud.rules.RuleHit;

import java.util.Arrays;
import java.util.List;

/** Rebuilds an Assessment from a stored check ("LARGE_AMOUNT:60,NEW_RECIPIENT:30"). */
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
                .map(parts -> new RuleHit(parts[0], parts.length > 1 ? Integer.parseInt(parts[1]) : 0, null))
                .toList();
    }
}
