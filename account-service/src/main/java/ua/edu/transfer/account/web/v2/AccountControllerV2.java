package ua.edu.transfer.account.web.v2;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.AccountResponseV2;
import ua.edu.transfer.common.web.PageResponse;
import ua.edu.transfer.account.mapper.AccountMapper;
import ua.edu.transfer.account.security.AccountAccess;
import ua.edu.transfer.account.service.AccountSearch;
import ua.edu.transfer.account.service.AccountService;
import ua.edu.transfer.account.web.v1.AccountControllerV1;

import java.util.UUID;

/** v2 only changes the response format (Money objects). Writes stay in v1: their contract did not change. */
@RestController
@RequestMapping("/api/v2/accounts")
@Tag(name = "Accounts v2")
public class AccountControllerV2 {

    private final AccountService service;
    private final AccountSearch search;
    private final AccountAccess access;

    public AccountControllerV2(AccountService service, AccountSearch search, AccountAccess access) {
        this.service = service;
        this.search = search;
        this.access = access;
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get account (v2: {amount, currency})")
    @PreAuthorize("@accountAccess.canAccess(#id, authentication)")
    public AccountResponseV2 get(@PathVariable UUID id) {
        return AccountMapper.toV2(service.get(id));
    }

    @GetMapping
    @Operation(summary = "List of  accounts (v2)")
    public ResponseEntity<PageResponse<AccountResponseV2>> list(
            @ParameterObject AccountFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable,
            Authentication authentication) {
        AccountSearch.Listing<Page<Account>> listing = search.list(access.restrict(filter, authentication), pageable);
        return AccountControllerV1.partial(ResponseEntity.ok(), listing)
                .body(PageResponse.from(listing.result().map(AccountMapper::toV2)));
    }
}
