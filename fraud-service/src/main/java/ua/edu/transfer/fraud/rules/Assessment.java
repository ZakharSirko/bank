package ua.edu.transfer.fraud.rules;

import ua.edu.transfer.fraud.domain.Decision;

import java.util.List;
import java.util.stream.Collectors;

/** Assessment result: total score, decision and the rules that fired. */
public record Assessment(int score, Decision decision, List<RuleHit> hits) {

    static final int REASON_MAX = 100; // length of Transfer.reason in transfer-service

    /** "LARGE_AMOUNT:60,NEW_RECIPIENT:30", as stored in the database. */
    public String rulesWithWeights() {
        return hits.stream().map(hit -> hit.code() + ":" + hit.weight()).collect(Collectors.joining(","));
    }

    public List<String> codes() {
        return hits.stream().map(RuleHit::code).toList();
    }

    /**
     * Reason for transfer-service (ends up in Transfer.reason): "FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90".
     * An approved transfer has no reason. Codes are cut so that they fit 100 characters together with the score.
     */
    public String reason() {
        if (decision == Decision.APPROVE) {
            return null;
        }
        String prefix = "FRAUD_" + decision.name() + ":";
        String suffix = ";score=" + score;
        String codes = String.join(",", codes());
        int room = REASON_MAX - prefix.length() - suffix.length();
        if (codes.length() > room) {
            codes = codes.substring(0, Math.max(0, room));
        }
        return prefix + codes + suffix;
    }
}
