package ua.edu.transfer.account.web.v1;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.account.dto.DepositRequest;
import ua.edu.transfer.account.dto.DepositResponse;
import ua.edu.transfer.account.dto.TransferStateResponse;
import ua.edu.transfer.common.security.CurrentUser;
import ua.edu.transfer.account.service.DepositService;
import ua.edu.transfer.account.service.MoneyInvariant;
import ua.edu.transfer.account.service.TransferStateService;

import java.util.UUID;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import java.util.List;
import ua.edu.transfer.account.service.StaleReservations;

/** Staff operations: deposits and a transfer's state on the account side (reconciliation). */
@RestController
@RequestMapping("/api/v1/accounts")
@Tag(name = "Account operations (staff)")
@PreAuthorize("hasAnyRole('OPERATOR', 'ADMIN')")
public class AccountOperationsController {

    private final DepositService deposits;
    private final TransferStateService transferState;
    private final MoneyInvariant moneyInvariant;
    private final StaleReservations staleReservations;

    public AccountOperationsController(DepositService deposits, TransferStateService transferState,
                                       MoneyInvariant moneyInvariant, StaleReservations staleReservations) {
        this.deposits = deposits;
        this.transferState = transferState;
        this.moneyInvariant = moneyInvariant;
        this.staleReservations = staleReservations;
    }

    @PostMapping("/{id}/deposits")
    @Operation(summary = "Deposit money to an account (OPERATOR/ADMIN)",
            description = "Idempotent by the Idempotency-Key header (per operator): a repeat returns 200 with "
                    + "Idempotent-Replay: true, the same key with a different body - 409.")
    @ApiResponse(responseCode = "201", description = "Deposited")
    @ApiResponse(responseCode = "400", description = "Validation error, missing Idempotency-Key or currency mismatch")
    @ApiResponse(responseCode = "409", description = "Account is not active or the key was reused with another body")
    public ResponseEntity<DepositResponse> deposit(@PathVariable UUID id,
                                                   @RequestHeader(value = "Idempotency-Key", required = false) String key,
                                                   @Valid @RequestBody DepositRequest request, Authentication auth) {
        DepositService.Result result = deposits.deposit(id, CurrentUser.id(auth), key, request);
        return result.replayed()
                ? ResponseEntity.ok().header("Idempotent-Replay", "true").body(DepositResponse.of(result.deposit()))
                : ResponseEntity.status(HttpStatus.CREATED).body(DepositResponse.of(result.deposit()));
    }

    @GetMapping("/transfer-state/{transferId}")
    @Operation(summary = "Money movements of a transfer on the account side (reconciliation of ACTION_REQUIRED)")
    public TransferStateResponse transferState(@PathVariable UUID transferId) {
        return transferState.state(transferId);
    }

    @GetMapping("/stale-reservations")
    @Operation(summary = "Reservations held longer than app.reservations.stale-after (oldest first, all shards)",
            description = "For reconciliation: each row's transfer is resolved by an operator; nothing is released here.")
    public List<StaleReservations.Stale> staleReservations(@RequestParam(defaultValue = "100") int limit) {
        if (limit < 1 || limit > 1000) {
            throw new InvalidRequestException("limit must be 1..1000");
        }
        return staleReservations.list(limit);
    }

    @GetMapping("/money-invariant")
    @Operation(summary = "Money invariant over all shards, with money in transit between them (exact when nothing is in flight)")
    public MoneyInvariant.Result moneyInvariant() {
        return moneyInvariant.check();
    }
}
