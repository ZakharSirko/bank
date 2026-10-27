package ua.edu.transfer.account.saga;

/** Outcome of a command; reply and reason are set only for REPLIED. */
public record CommandResult(Status status, String reply, String reason) {

    public enum Status {
        REPLIED,    // executed or refused; the reply is in the outbox
        DUPLICATE,  // a command with this commandId was already processed
        IGNORED     // unknown command type
    }

    static CommandResult replied(SagaReplyType type, String reason) {
        return new CommandResult(Status.REPLIED, type.wireName(), reason);
    }

    static CommandResult of(Status status) {
        return new CommandResult(status, null, null);
    }
}
