package ua.edu.transfer.transfers.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ua.edu.transfer.transfers.domain.SagaVersion;
import ua.edu.transfer.transfers.dto.CreateResult;
import ua.edu.transfer.transfers.dto.CreateTransferRequest;
import ua.edu.transfer.transfers.dto.TransferMapper;
import ua.edu.transfer.transfers.dto.TransferResponse;
import ua.edu.transfer.common.security.CurrentUser;
import ua.edu.transfer.transfers.service.TransferCommandService;

import java.net.URI;

/**
 * Creating transfers with the other saga versions (for comparison). Body, headers, idempotency and permissions as in
 * POST /api/v1/transfers; reads, history and review are the shared /api/v1/transfers/{id}/... endpoints of all versions.
 */
@RestController
@Tag(name = "Transfers: saga versions")
public class TransferVersionsController {

    private final TransferCommandService commands;

    public TransferVersionsController(TransferCommandService commands) {
        this.commands = commands;
    }

    @PostMapping("/api/v2/transfers")
    @Operation(summary = "Create a transfer executed by the choreography saga (v2)",
            description = "No central coordinator: participants react to each other's events in transfer.choreography; "
                    + "the transfer status is a projection of those events.")
    @ApiResponse(responseCode = "202", description = "Transfer accepted")
    @PreAuthorize("hasRole('CLIENT')")
    public ResponseEntity<TransferResponse> createV2(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                                     @Valid @RequestBody CreateTransferRequest request,
                                                     Authentication authentication) {
        return create(SagaVersion.CHOREOGRAPHY, idempotencyKey, request, authentication);
    }

    @PostMapping("/api/v3/transfers")
    @Operation(summary = "Create a transfer executed by the risk-adaptive speculative saga (v3, RASS)",
            description = "Per transfer the saga chooses SPECULATIVE (fraud check and reservation in parallel, then an "
                    + "atomic settlement) or CONSERVATIVE (sequential) from an online risk estimate and measured costs.")
    @ApiResponse(responseCode = "202", description = "Transfer accepted")
    @PreAuthorize("hasRole('CLIENT')")
    public ResponseEntity<TransferResponse> createV3(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                                     @Valid @RequestBody CreateTransferRequest request,
                                                     Authentication authentication) {
        return create(SagaVersion.PARALLEL, idempotencyKey, request, authentication);
    }

    private ResponseEntity<TransferResponse> create(SagaVersion version, String idempotencyKey,
                                                    CreateTransferRequest request, Authentication authentication) {
        CreateResult result = commands.create(version, CurrentUser.id(authentication), idempotencyKey, request);
        TransferResponse body = TransferMapper.toResponse(result.transfer());
        if (!result.created()) {
            return ResponseEntity.ok().header("Idempotent-Replay", "true").body(body);
        }
        return ResponseEntity.accepted().location(URI.create("/api/v1/transfers/" + body.id())).body(body);
    }
}
