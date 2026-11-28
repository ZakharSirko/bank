package ua.edu.transfer.fraud.rules;

import org.junit.jupiter.api.Test;
import ua.edu.transfer.fraud.domain.Decision;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static ua.edu.transfer.fraud.rules.RulesFixture.*;

/** Score aggregation over all rules and the decision at thresholds 50 / 100. */
class RiskEngineTest {

    final FraudProperties props = properties();
    final RiskEngine engine = new RiskEngine(List.of(new AmountRule(props), new VelocityRule(props),
            new NewRecipientRule(props), new BlocklistRule(props), new NightTimeRule(props)), props);

    @Test
    void ordinaryTransfer_isApproved_withoutReason() {
        Assessment assessment = engine.assess(context("300").build());
        assertThat(assessment.decision()).isEqualTo(Decision.APPROVE);
        assertThat(assessment.score()).isZero();
        assertThat(assessment.reason()).isNull();
    }

    @Test
    void newRecipientAlone_staysBelowReview() {
        Assessment assessment = engine.assess(context("15000").newRecipient().build());
        assertThat(assessment.score()).isEqualTo(30);
        assertThat(assessment.decision()).isEqualTo(Decision.APPROVE);
    }

    @Test
    void newRecipientAtNight_addsUpToReview() {
        Assessment assessment = engine.assess(context("25000").newRecipient().at(NIGHT).build());
        assertThat(assessment.score()).isEqualTo(50);
        assertThat(assessment.decision()).isEqualTo(Decision.REVIEW);
        assertThat(assessment.reason()).isEqualTo("FRAUD_REVIEW:NEW_RECIPIENT,NIGHT_TIME;score=50");
    }

    @Test
    void largeAmount_toNewRecipient_isReview_withBothReasons() {
        Assessment assessment = engine.assess(context("60000").newRecipient().build());
        assertThat(assessment.score()).isEqualTo(90);
        assertThat(assessment.decision()).isEqualTo(Decision.REVIEW);
        assertThat(assessment.rulesWithWeights()).isEqualTo("LARGE_AMOUNT:60,NEW_RECIPIENT:30");
    }

    @Test
    void largeAmount_newRecipient_atNight_crossesReject() {
        Assessment assessment = engine.assess(context("60000").newRecipient().at(NIGHT).build());
        assertThat(assessment.score()).isEqualTo(110);
        assertThat(assessment.decision()).isEqualTo(Decision.REJECT);
    }

    @Test
    void veryLargeAmount_orBlocklist_rejectOnTheirOwn() {
        assertThat(engine.assess(context("500000").build()).decision()).isEqualTo(Decision.REJECT);
        Assessment blocked = engine.assess(context("1").destinationBlocked().build());
        assertThat(blocked.decision()).isEqualTo(Decision.REJECT);
        assertThat(blocked.reason()).isEqualTo("FRAUD_REJECT:BLOCKLISTED_ACCOUNT;score=100");
    }

    @Test
    void frequencyAndVolumeTogether_reject() {
        Assessment assessment = engine.assess(context("5000").recent(12, "99000").build());
        assertThat(assessment.score()).isEqualTo(100);
        assertThat(assessment.decision()).isEqualTo(Decision.REJECT);
    }

    @Test
    void reason_neverExceeds100Characters() {
        Assessment assessment = new Assessment(250, Decision.REJECT, List.of(
                new RuleHit("VERY_LARGE_AMOUNT", 100, null), new RuleHit("HIGH_FREQUENCY", 50, null),
                new RuleHit("HIGH_VOLUME", 50, null), new RuleHit("NEW_RECIPIENT", 30, null),
                new RuleHit("NIGHT_TIME", 20, null), new RuleHit("BLOCKLISTED_ACCOUNT", 100, null)));
        assertThat(assessment.reason()).hasSizeLessThanOrEqualTo(100).startsWith("FRAUD_REJECT:VERY_LARGE_AMOUNT").endsWith(";score=250");
    }
}
