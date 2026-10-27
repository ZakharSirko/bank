package ua.edu.transfer.fraud.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.fraud.domain.BlockedAccount;
import ua.edu.transfer.fraud.dto.BlockRequest;
import ua.edu.transfer.fraud.dto.BlockedAccountResponse;
import ua.edu.transfer.fraud.repository.BlockedAccountRepository;
import ua.edu.transfer.common.web.error.ConflictException;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Чорний список рахунків. Переглядати можуть працівники банку, змінювати - лише ADMIN
 * (кожна зміна пишеться в лог аудиту з sub адміністратора). Діє на нові перевірки одразу.
 */
@RestController
@RequestMapping("/api/v1/fraud/blocklist")
@Tag(name = "Fraud blocklist")
public class BlocklistController {

    private static final Logger audit = LoggerFactory.getLogger("fraud.audit");

    private final BlockedAccountRepository blocklist;

    public BlocklistController(BlockedAccountRepository blocklist) {
        this.blocklist = blocklist;
    }

    @GetMapping
    @PreAuthorize("hasAnyRole('OPERATOR', 'ADMIN')")
    @Operation(summary = "Blocklisted accounts")
    public List<BlockedAccountResponse> list() {
        return blocklist.findAllByOrderByAddedAtDesc().stream().map(BlockedAccountResponse::of).toList();
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @PreAuthorize("hasRole('ADMIN')")
    @Transactional
    @Operation(summary = "Add an account to the blocklist (ADMIN)")
    public BlockedAccountResponse add(@Valid @RequestBody BlockRequest request, Authentication auth) {
        if (blocklist.existsById(request.accountId())) {
            throw new ConflictException("Account " + request.accountId() + " is already blocklisted");
        }
        BlockedAccount saved = blocklist.save(new BlockedAccount(request.accountId(), request.reason(),
                auth.getName(), Instant.now()));
        audit.info("Blocklisted account {} by {}: {}", request.accountId(), auth.getName(), request.reason());
        return BlockedAccountResponse.of(saved);
    }

    @DeleteMapping("/{accountId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @PreAuthorize("hasRole('ADMIN')")
    @Transactional
    @Operation(summary = "Remove an account from the blocklist (ADMIN); idempotent")
    public void remove(@PathVariable UUID accountId, Authentication auth) {
        if (blocklist.existsById(accountId)) {
            blocklist.deleteById(accountId);
            audit.info("Removed account {} from blocklist by {}", accountId, auth.getName());
        }
    }
}
