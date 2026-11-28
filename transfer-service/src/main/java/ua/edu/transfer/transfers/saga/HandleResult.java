package ua.edu.transfer.transfers.saga;

public enum HandleResult {
    APPLIED,            // transition applied
    DUPLICATE,          // a message with this id was already processed
    IGNORED,            // this message is not expected in the current state
    UNKNOWN_TRANSFER    // no transfer with this id
}
