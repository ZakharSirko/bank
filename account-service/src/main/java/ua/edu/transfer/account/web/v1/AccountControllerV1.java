package ua.edu.transfer.account.web.v1;

import ua.edu.transfer.common.web.PageResponse;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Page;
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
import ua.edu.transfer.account.service.AccountOpening;
import ua.edu.transfer.account.service.AccountSearch;
import ua.edu.transfer.account.service.AccountService;
import ua.edu.transfer.common.web.error.InvalidRequestException;

import java.net.URI;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Access: CLIENT only its own accounts (ownerId = token sub); OPERATOR/ADMIN all accounts, and only they change the
 * status (blocking). Rules: {@link AccountAccess}.
 */
@RestController
@RequestMapping("/api/v1/accounts")
@Tag(name = "Accounts v1")
public class AccountControllerV1 {

    private final AccountService service;
    private final AccountOpening opening;
    private final AccountSearch search;
    private final AccountAccess access;

    public AccountControllerV1(AccountService service, AccountOpening opening, AccountSearch search, AccountAccess access) {
        this.service = service;
        this.opening = opening;
        this.search = search;
        this.access = access;
    }

    @PostMapping
    @Operation(summary = "Open an account")
    @ApiResponse(responseCode = "201", description = "Open an account")
    @ApiResponse(responseCode = "400", description = "Validation error")
    @ApiResponse(responseCode = "403", description = "A client may open accounts only for themselves (ownerId = token subject)")
    @PreAuthorize("@accountAccess.canOpenFor(#request.ownerId(), authentication)")
    public ResponseEntity<AccountResponse> create(@Valid @RequestBody CreateAccountRequest request) {
        Account account = opening.open(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(account.getId()).toUri();
        return ResponseEntity.created(location).body(AccountMapper.toV1(account));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get a Account by id")
    @ApiResponse(responseCode = "404", description = "Account not found")
    @ApiResponse(responseCode = "403", description = "Account belongs to another client")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
    public AccountResponse get(@PathVariable UUID id) {
        return AccountMapper.toV1(service.get(id));
    }

    @GetMapping
    @Operation(summary = "List of accounts with filtering, pagination, and sorting",
            description = "Sorting: sort=<field>,<asc|desc>. \n" + "Allowed fields: createdAt, name, balance, currency, status. "
                    + "Max size = 100.")
    @ApiResponse(responseCode = "200", description = "X-Partial-Results: shards=N,... when some account database shard "
            + "could not be read (its accounts are missing)")
    public ResponseEntity<PageResponse<AccountResponse>> list(
            @ParameterObject AccountFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable,
            Authentication authentication) {
        AccountFilter visible = access.restrict(filter, authentication); // a client sees only its own
        AccountSearch.Listing<Page<Account>> listing = search.list(visible, pageable);
        return partial(ResponseEntity.ok(), listing).body(PageResponse.from(listing.result().map(AccountMapper::toV1)));
    }

    @GetMapping("/scroll")
    @Operation(summary = "Accounts page by page with a cursor (newest first); the cost does not grow with the position",
            description = "First page without cursor; then cursor = nextCursor of the previous page. Max size = 100.")
    public AccountScrollResponse<AccountResponse> scroll(@ParameterObject AccountFilter filter,
                                                        @RequestParam(required = false) String cursor,
                                                        @RequestParam(defaultValue = "20") int size,
                                                        Authentication authentication) {
        if (size < 1 || size > PageResponse.MAX_PAGE_SIZE) {
            throw new InvalidRequestException("size must be 1.." + PageResponse.MAX_PAGE_SIZE);
        }
        AccountSearch.Listing<AccountSearch.Scroll> listing = search.scroll(access.restrict(filter, authentication), cursor,
                size);
        return new AccountScrollResponse<>(listing.result().content().stream().map(AccountMapper::toV1).toList(),
                listing.result().nextCursor(), listing.partial(), listing.unavailableShards());
    }

    /** Marks a list that misses the accounts of a shard that could not be read. */
    public static ResponseEntity.BodyBuilder partial(ResponseEntity.BodyBuilder response, AccountSearch.Listing<?> listing) {
        if (listing.partial()) {
            response.header("X-Partial-Results", "shards=" + listing.unavailableShards().stream().map(String::valueOf)
                    .collect(Collectors.joining(",")));
        }
        return response;
    }

    @PutMapping("/{id}")
    @Operation(summary = "Replace the editable account fields (name, dailyLimit)")
    @ApiResponse(responseCode = "409", description = "Account closed or version conflict")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
    public AccountResponse update(@PathVariable UUID id, @Valid @RequestBody UpdateAccountRequest request) {
        return AccountMapper.toV1(service.update(id, request));
    }

    @PatchMapping("/{id}/status")
    @Operation(summary = "Change status (ACTIVE / BLOCKED / CLOSED)")
    @ApiResponse(responseCode = "409", description = "Invalid status transition")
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
