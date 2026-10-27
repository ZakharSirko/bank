package ua.edu.transfer.fraud.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.data.web.PageableDefault;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.fraud.domain.Decision;
import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.dto.FraudCheckResponse;
import ua.edu.transfer.fraud.dto.PageResponse;
import ua.edu.transfer.fraud.repository.FraudCheckRepository;
import ua.edu.transfer.common.web.error.InvalidRequestException;
import ua.edu.transfer.common.web.error.NotFoundException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Перевірки антифроду - лише для працівників банку. */
@RestController
@RequestMapping("/api/v1/fraud/checks")
@Tag(name = "Fraud checks")
@PreAuthorize("hasAnyRole('OPERATOR', 'ADMIN')")
public class FraudCheckController {

    static final int MAX_PAGE_SIZE = 100;
    static final Set<String> SORTABLE = Set.of("checkedAt", "score", "amount");

    private final FraudCheckRepository checks;

    public FraudCheckController(FraudCheckRepository checks) {
        this.checks = checks;
    }

    @GetMapping("/{transferId}")
    @Operation(summary = "Fraud check of a transfer: decision, score and triggered rules")
    public FraudCheckResponse get(@PathVariable UUID transferId) {
        return checks.findById(transferId).map(FraudCheckResponse::of)
                .orElseThrow(() -> new NotFoundException("No fraud check for transfer " + transferId));
    }

    @GetMapping
    @Operation(summary = "Fraud checks with filters and pagination",
            description = "accountId matches source or destination; range checkedAt [from, to); sort: checkedAt, score, amount")
    public PageResponse<FraudCheckResponse> list(
            @RequestParam(required = false) Decision decision,
            @RequestParam(required = false) UUID initiatorId,
            @RequestParam(required = false) UUID accountId,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @PageableDefault(size = 20, sort = "checkedAt", direction = Sort.Direction.DESC) Pageable pageable) {
        pageable.getSort().forEach(o -> {
            if (!SORTABLE.contains(o.getProperty())) {
                throw new InvalidRequestException("Sorting by '" + o.getProperty() + "' is not supported. Allowed: " + SORTABLE);
            }
        });
        Pageable bounded = PageRequest.of(pageable.getPageNumber(), Math.min(pageable.getPageSize(), MAX_PAGE_SIZE),
                pageable.getSort().and(Sort.by("transferId")));
        Specification<FraudCheck> spec = (root, query, cb) -> {
            List<Predicate> p = new ArrayList<>();
            if (decision != null) p.add(cb.equal(root.get("decision"), decision));
            if (initiatorId != null) p.add(cb.equal(root.get("initiatorId"), initiatorId));
            if (accountId != null) p.add(cb.or(cb.equal(root.get("sourceAccountId"), accountId),
                    cb.equal(root.get("destinationAccountId"), accountId)));
            if (from != null) p.add(cb.greaterThanOrEqualTo(root.get("checkedAt"), from));
            if (to != null) p.add(cb.lessThan(root.get("checkedAt"), to));
            return cb.and(p.toArray(Predicate[]::new));
        };
        return PageResponse.from(checks.findAll(spec, bounded).map(FraudCheckResponse::of));
    }
}
