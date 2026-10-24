package ua.edu.transfer.fraud.rules;

import ua.edu.transfer.fraud.domain.Decision;

import java.util.List;
import java.util.stream.Collectors;

/** Результат оцінки: сумарний score, рішення і правила, що спрацювали. */
public record Assessment(int score, Decision decision, List<RuleHit> hits) {

    static final int REASON_MAX = 100; // довжина Transfer.reason у transfer-service

    /** "LARGE_AMOUNT:60,NEW_RECIPIENT:30" - для зберігання в БД. */
    public String rulesWithWeights() {
        return hits.stream().map(h -> h.code() + ":" + h.weight()).collect(Collectors.joining(","));
    }

    public List<String> codes() {
        return hits.stream().map(RuleHit::code).toList();
    }

    /**
     * Причина для transfer-service (потрапляє в Transfer.reason): "FRAUD_REVIEW:LARGE_AMOUNT,NEW_RECIPIENT;score=90".
     * Для схваленого переказу причини немає. Коди обрізаються, щоб уміститися в 100 символів разом зі score.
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
