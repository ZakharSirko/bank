package ua.edu.transfer.transfers.exception;

import ua.edu.transfer.common.web.error.NotFoundException;
import java.util.UUID;

public class TransferNotFoundException extends NotFoundException {
    public TransferNotFoundException(UUID id) {
        super("Transfer not found", "Transfer with id " + id + " was not found");
    }
}
