package ua.edu.transfer.history.exception;

import ua.edu.transfer.common.web.error.NotFoundException;
public class TransactionNotFoundException extends NotFoundException {
    public TransactionNotFoundException(String id) {
        super("Transaction not found", "Transaction with id " + id + " was not found");
    }
}
