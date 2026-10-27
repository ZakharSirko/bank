package ua.edu.transfer.account.web.v1;

import ua.edu.transfer.common.web.PageResponse;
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
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.*;
import ua.edu.transfer.account.mapper.AccountMapper;
import ua.edu.transfer.account.security.AccountAccess;
import ua.edu.transfer.account.service.AccountService;

import java.net.URI;
import java.util.UUID;

/**
 * Доступ: CLIENT - лише власні рахунки (ownerId = sub токена); OPERATOR/ADMIN - усі рахунки,
 * зміна статусу (блокування) - лише вони. Правила - в {@link AccountAccess}.
 */
@RestController
@RequestMapping("/api/v1/accounts")
@Tag(name = "Accounts v1")
public class AccountControllerV1 {

    private final AccountService service;
    private final AccountAccess access;

    public AccountControllerV1(AccountService service, AccountAccess access) {
        this.service = service;
        this.access = access;
    }

    @PostMapping
    @Operation(summary = "Open an account")
    @ApiResponse(responseCode = "201", description = "Open an account")
    @ApiResponse(responseCode = "400", description = "Validation error")
    @ApiResponse(responseCode = "403", description = "A client may open accounts only for themselves (ownerId = token subject)")
    @PreAuthorize("@accountAccess.canOpenFor(#request.ownerId(), authentication)")
    public ResponseEntity<AccountResponse> create(@Valid @RequestBody CreateAccountRequest request) {
        Account account = service.create(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(account.getId()).toUri();
        return ResponseEntity.created(location).body(AccountMapper.toV1(account));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get a Account by id")
    @ApiResponse(responseCode = "404", description = "\n" + "Account not found")
    @ApiResponse(responseCode = "403", description = "Account belongs to another client")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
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
                    direction = Sort.Direction.DESC) Pageable pageable,
            Authentication authentication) {
        AccountFilter visible = access.restrict(filter, authentication); // клієнт бачить лише свої
        return PageResponse.from(service.search(visible, pageable).map(AccountMapper::toV1));
    }

    @PutMapping("/{id}")
    @Operation(summary = "\n" + "Completely replace the editable invoice fields. (name, dailyLimit)")
    @ApiResponse(responseCode = "409", description = "\n" + "Account closed or version conflict")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
    public AccountResponse update(@PathVariable UUID id, @Valid @RequestBody UpdateAccountRequest request) {
        return AccountMapper.toV1(service.update(id, request));
    }

    @PatchMapping("/{id}/status")
    @Operation(summary = "\n" + "Change status (ACTIVE / BLOCKED / CLOSED)")
    @ApiResponse(responseCode = "409", description = "\n" + "Invalid status transition")
    @ApiResponse(responseCode = "403", description = "Only OPERATOR or ADMIN")
    @PreAuthorize("hasAnyRole('OPERATOR', 'ADMIN')")
    public AccountResponse changeStatus(@PathVariable UUID id, @Valid @RequestBody ChangeStatusRequest request) {
        return AccountMapper.toV1(service.changeStatus(id, request.status()));
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @Operation(summary = "Close account")
    @ApiResponse(responseCode = "409", description = "The balance is non-zero.")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
    public void close(@PathVariable UUID id) {
        service.close(id);
    }
}
