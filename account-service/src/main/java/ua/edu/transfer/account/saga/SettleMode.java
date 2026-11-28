package ua.edu.transfer.account.saga;

/**
 * How the v3 SettleTransfer moves the money (app.saga.settle-mode).
 * <ul>
 *   <li>ATOMIC: credit and debit in one local transaction when both accounts are in one database; asynchronously, as
 *       ASYNC_CREDIT, when they are in different shards (no local transaction spans them).</li>
 *   <li>ASYNC_CREDIT: always asynchronously: the sender's transaction debits, records the credit as sent and puts it in
 *       the outbox, and replies Settled; the beneficiary's shard books it when the message arrives
 *       ({@link AsyncCredits}). Lets the cost of the asynchronous path be measured on one database too.</li>
 * </ul>
 */
public enum SettleMode {
    ATOMIC, ASYNC_CREDIT
}
