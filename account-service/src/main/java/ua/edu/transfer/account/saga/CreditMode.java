package ua.edu.transfer.account.saga;

/**
 * How a transfer credits the beneficiary (app.credits.mode).
 * <ul>
 *   <li>DIRECT: the beneficiary's account row is locked and its balance changes in the saga step's transaction.</li>
 *   <li>DEFERRED: the step only writes a CREDIT booking (an immutable ledger_entries row, applied_at = NULL) under the
 *       transfer's reservation lock, without locking the beneficiary; {@link CreditFolder} folds it into the balance.
 *       Credits commute (+x does not depend on order and never makes a balance negative), so they need no serialisation
 *       on the beneficiary's row. Available funds = balance - reserved: credits not folded yet cannot be spent.</li>
 * </ul>
 */
public enum CreditMode {
    DIRECT, DEFERRED
}
