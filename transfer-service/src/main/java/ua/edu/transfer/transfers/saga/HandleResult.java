package ua.edu.transfer.transfers.saga;

public enum HandleResult {
    APPLIED,            // перехід виконано
    DUPLICATE,          // повідомлення з таким id уже оброблено
    IGNORED,            // у поточному стані таке повідомлення не очікується
    UNKNOWN_TRANSFER    // переказу з таким id немає
}
