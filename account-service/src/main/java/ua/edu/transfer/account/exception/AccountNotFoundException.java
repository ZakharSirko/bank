package ua.edu.transfer.account.exception;

import ua.edu.transfer.common.web.error.NotFoundException;
import java.util.UUID;

public class AccountNotFoundException extends NotFoundException {
    public AccountNotFoundException(UUID id) {
        super("Account not found", "Account with id " + id + " was not found");
    }
}
