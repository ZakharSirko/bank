package ua.edu.transfer.history.dto;

import ua.edu.transfer.history.domain.TransactionRecord;

/** created=false, an event with this eventId has already been accepted. */
public record IngestResult(TransactionRecord record, boolean created) {
}
