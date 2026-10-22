package ua.edu.transfer.account.web.v1;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.*;
import ua.edu.transfer.account.mapper.AccountMapper;
import ua.edu.transfer.account.service.AccountService;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/accounts")
@Tag(name = "Accounts v1")
public class AccountControllerV1 {

    private final AccountService service;

    public AccountControllerV1(AccountService service) {
        this.service = service;
    }

    @PostMapping
    @Operation(summary = "Open an account")
    @ApiResponse(responseCode = "201", description = "Open an account")
    @ApiResponse(responseCode = "400", description = "Validation error")
    public ResponseEntity<AccountResponse> create(@Valid @RequestBody CreateAccountRequest request) {
        Account account = service.create(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(account.getId()).toUri();
        return ResponseEntity.created(location).body(AccountMapper.toV1(account));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get a Account by id")
    @ApiResponse(responseCode = "404", description = "\n" + "Account not found")
    public AccountResponse get(@PathVariable UUID id) {
        return AccountMapper.toV1(service.get(id));
    }

    @GetMapping
    @Operation(summary = "\n" +"List of accounts with filtering, pagination, and sorting",
            description = "Sorting: sort=<field>,<asc|desc>. \n" + "Allowed fields: createdAt, name, balance, currency, status. "
                    + "Max size = 100.")
    public PageResponse<AccountResponse> list(
            @ParameterObject AccountFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable) {
        return PageResponse.from(service.search(filter, pageable).map(AccountMapper::toV1));
    }

    @PutMapping("/{id}")
    @Operation(summary = "\n" + "Completely replace the editable invoice fields. (name, dailyLimit)")
    @ApiResponse(responseCode = "409", description = "\n" + "Account closed or version conflict")
    public AccountResponse update(@PathVariable UUID id, @Valid @RequestBody UpdateAccountRequest request) {
        return AccountMapper.toV1(service.update(id, request));
    }

    @PatchMapping("/{id}/status")
    @Operation(summary = "\n" + "Change status (ACTIVE / BLOCKED / CLOSED)")
    @ApiResponse(responseCode = "409", description = "\n" + "Invalid status transition")
    public AccountResponse changeStatus(@PathVariable UUID id, @Valid @RequestBody ChangeStatusRequest request) {
        return AccountMapper.toV1(service.changeStatus(id, request.status()));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @Operation(summary = "Close account")
    @ApiResponse(responseCode = "409", description = "The balance is non-zero.")
    public void close(@PathVariable UUID id) {
        service.close(id);
    }
}
