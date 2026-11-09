package ua.edu.transfer.account.saga;

import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Entry point for account.credits messages ({@link AsyncCredits#receive}), in the credited account's shard. */
@Component
public class CreditReceiver {

    private final AsyncCredits credits;

    CreditReceiver(AsyncCredits credits) {
        this.credits = credits;
    }

    @Transactional
    public void receive(CreditMessage message) {
        credits.receive(message);
    }
}
