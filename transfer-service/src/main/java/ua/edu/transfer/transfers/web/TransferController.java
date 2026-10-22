package ua.edu.transfer.transfers.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;
import ua.edu.transfer.transfers.dto.*;
import ua.edu.transfer.transfers.saga.TransferSagaService;
import ua.edu.transfer.transfers.service.TransferCommandService;
import ua.edu.transfer.transfers.service.TransferQueryService;

import java.net.URI;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/transfers")
@Tag(name = "Transfers")
public class TransferController {

    private final TransferCommandService commands;
    private final TransferQueryService queries;
    private final TransferSagaService saga;

    public TransferController(TransferCommandService commands, TransferQueryService queries,
                              TransferSagaService saga) {
        this.commands = commands;
        this.queries = queries;
        this.saga = saga;
    }

    @PostMapping
    @Operation(summary = "Accept a transfer for execution (asynchronously)",
            description = "Returns a 202 immediately after the transfer is recorded; track the subsequent progress of the saga via GET /{id}. "
                    + "The Idempotency-Key header is mandatory: repeating the same request returns the existing transfer.")
    @ApiResponse(responseCode = "202", description = "Transfer accepted, Location points to the resource")
    @ApiResponse(responseCode = "200", description = "Idempotent replay: returns the already created transfer (Idempotent-Replay: true)")
    @ApiResponse(responseCode = "400", description = "Validation error or missing Idempotency-Key")
    @ApiResponse(responseCode = "409", description = "Idempotency-Key already used for another request")
    public ResponseEntity<TransferResponse> create(@RequestHeader("Idempotency-Key") String idempotencyKey,
                                                   @Valid @RequestBody CreateTransferRequest request) {
        CreateResult result = commands.create(idempotencyKey, request);
        TransferResponse body = TransferMapper.toResponse(result.transfer());
        if (!result.created()) {
            return ResponseEntity.ok().header("Idempotent-Replay", "true").body(body);
        }
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(body.id()).toUri();
        return ResponseEntity.accepted().location(location).body(body);
    }

    @GetMapping("/{id}")
    @Operation(summary = "\n" + "Transfer status")
    @ApiResponse(responseCode = "404", description = "Transfer not found")
    public TransferResponse get(@PathVariable UUID id) {
        return TransferMapper.toResponse(queries.get(id));
    }

    @GetMapping("/{id}/history")
    @Operation(summary = "\n" + "Saga transition history (audit)")
    public List<HistoryEntryResponse> history(@PathVariable UUID id) {
        return queries.history(id).stream().map(TransferMapper::toResponse).toList();
    }

    @GetMapping
    @Operation(summary = "List of transfers with filtering, pagination, and sorting",
            description = "Range createdAt: [from, to). Sorting: sort=<field>,<asc|desc>, fields: createdAt, amount, status. "
                    + "Maximum size = 100.")
    public PageResponse<TransferResponse> list(
            @ParameterObject TransferFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable) {
        return PageResponse.from(queries.search(filter, pageable).map(TransferMapper::toResponse));
    }

    @PostMapping("/{id}/review")
    @Operation(summary = "\n" + "Operator decision regarding a transfer during manual review",
            description = "Possible only for status MANUAL_REVIEW. Authentication and roles are not yet connected.")
    @ApiResponse(responseCode = "409", description = "Transfer is not in manual review")
    public TransferResponse review(@PathVariable UUID id, @Valid @RequestBody ReviewRequest request) {
        return TransferMapper.toResponse(saga.review(id, request.decision(), request.comment()));
    }
}
