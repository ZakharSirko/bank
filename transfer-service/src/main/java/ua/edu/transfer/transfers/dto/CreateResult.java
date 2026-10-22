package ua.edu.transfer.transfers.dto;

import ua.edu.transfer.transfers.domain.Transfer;

/** created=false означає ідемпотентний повтор: повертаємо вже існуючий переказ. */
public record CreateResult(Transfer transfer, boolean created) {
}
