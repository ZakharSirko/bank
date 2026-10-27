package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.Transfer;

/** created=false means an idempotent repeat: the existing transfer is returned. */
public record CreateResult(Transfer transfer, boolean created) {
}
