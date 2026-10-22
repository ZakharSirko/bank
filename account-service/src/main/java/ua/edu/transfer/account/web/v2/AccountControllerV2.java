package ua.edu.transfer.account.web.v2;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springdoc.core.annotations.ParameterObject;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.account.dto.AccountFilter;
import ua.edu.transfer.account.dto.AccountResponseV2;
import ua.edu.transfer.account.dto.PageResponse;
import ua.edu.transfer.account.mapper.AccountMapper;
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

    public AccountControllerV2(AccountService service) {
        this.service = service;
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get account (v2: {amount, currency})")
    public AccountResponseV2 get(@PathVariable UUID id) {
        return AccountMapper.toV2(service.get(id));
    }

    @GetMapping
    @Operation(summary = "List of  accounts (v2)")
    public PageResponse<AccountResponseV2> list(
            @ParameterObject AccountFilter filter,
            @ParameterObject @PageableDefault(size = 20, sort = "createdAt",
                    direction = Sort.Direction.DESC) Pageable pageable) {
        return PageResponse.from(service.search(filter, pageable).map(AccountMapper::toV2));
    }
}
