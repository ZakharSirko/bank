package ua.edu.transfer.account.dto;

import jakarta.validation.constraints.NotNull;
import ua.edu.transfer.account.domain.AccountStatus;

public record ChangeStatusRequest(@NotNull AccountStatus status) {
}
