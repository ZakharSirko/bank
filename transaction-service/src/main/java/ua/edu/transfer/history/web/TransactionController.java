package ua.edu.transfer.history.web;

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
import ua.edu.transfer.history.dto.*;
import ua.edu.transfer.history.service.TransactionService;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
@Tag(name = "Transactions")
public class TransactionController {

    private final TransactionService service;

    public TransactionController(TransactionService service) {
        this.service = service;
    }

    @PostMapping("/transactions")
    @Operation(summary = "Event with a history")
    @ApiResponse(responseCode = "201", description = "New operation")
    @ApiResponse(responseCode = "200", description = "\n" + "An event with this eventId has already been accepted: the existing record is returned.")
    @ApiResponse(responseCode = "409", description = "eventId has already been used for another transaction.")
    public ResponseEntity<TransactionResponse> ingest(@Valid @RequestBody IngestTransactionRequest request) {
        IngestResult result = service.ingest(request);
        TransactionResponse body = TransactionMapper.toResponse(result.record());
        if (!result.created()) {
            return ResponseEntity.ok().header("Idempotent-Replay", "true").body(body);
        }
        URI location = ServletUriComponentsBuilder.fromCurrentContextPath()
                .path("/api/v1/transactions/{id}").buildAndExpand(body.id()).toUri();
        return ResponseEntity.created(location).body(body);
    }

    @GetMapping("/transactions/{id}")
    @Operation(summary = "Get transaction by id")
    @ApiResponse(responseCode = "404", description = "Transaction not found")
    public TransactionResponse get(@PathVariable String id) {
        return TransactionMapper.toResponse(service.get(id));
    }

    @GetMapping("/accounts/{accountId}/transactions")
    @Operation(summary = "Account statement with filters, pagination, and sorting",
            description = "Time range [from, to). Sorting: sort=<field>,<asc|desc>; fields: bookedAt, amount, category. "
                    + "Maximum size = 100.")
    public PageResponse<TransactionResponse> list(
            @PathVariable UUID accountId,
            @ParameterObject TransactionFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "bookedAt",
                    direction = Sort.Direction.DESC) Pageable pageable) {
        return PageResponse.from(service.search(accountId, filter, pageable).map(TransactionMapper::toResponse));
    }
}
