package ua.edu.transfer.account.saga;

/** Результат обробки команди; reply і reason заповнені лише для REPLIED. */
public record CommandResult(Status status, String reply, String reason) {

    public enum Status {
        REPLIED,    // команду виконано або відхилено, відповідь записано в outbox
        DUPLICATE,  // команду з таким commandId уже оброблено
        IGNORED,    // невідомий тип команди
        UNRESOLVED  // стан суперечливий, відповіді немає: оркестратор після таймаутів віддасть переказ на звірку
    }

    static CommandResult replied(SagaReplyType type, String reason) {
        return new CommandResult(Status.REPLIED, type.wireName(), reason);
    }

    static CommandResult of(Status status) {
        return new CommandResult(status, null, null);
    }
}
