package ua.edu.transfer.account.web.v2;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.AccountResponseV2;
import ua.edu.transfer.account.dto.PageResponse;
import ua.edu.transfer.account.mapper.AccountMapper;
import ua.edu.transfer.account.security.AccountAccess;
import ua.edu.transfer.account.service.AccountService;

import java.util.UUID;

/**
 * v2 змінює лише формат відповіді (Money-об'єкти). Операції запису лишаються у v1:
 * їхній контракт не змінювався, тож дублювати їх немає потреби.
 */
@RestController
@RequestMapping("/api/v2/accounts")
@Tag(name = "Accounts v2")
public class AccountControllerV2 {

    private final AccountService service;
    private final AccountAccess access;

    public AccountControllerV2(AccountService service, AccountAccess access) {
        this.service = service;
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
    public PageResponse<AccountResponseV2> list(
            @ParameterObject AccountFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable,
            Authentication authentication) {
        return PageResponse.from(service.search(access.restrict(filter, authentication), pageable)
                .map(AccountMapper::toV2));
    }
}
