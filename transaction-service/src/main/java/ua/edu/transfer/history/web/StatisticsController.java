package ua.edu.transfer.history.web;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.dto.CategoryTotal;
import ua.edu.transfer.history.dto.CounterpartyTotal;
import ua.edu.transfer.history.dto.DailyTurnover;
import ua.edu.transfer.history.dto.StatementSummary;
import ua.edu.transfer.history.service.StatisticsService;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Перевірка доступу виконується до звернення до кешу: закешована статистика не віддається чужому клієнту. */
@RestController
@RequestMapping("/api/v1/accounts/{accountId}/statistics")
@Tag(name = "Statistics")
@PreAuthorize("@historyAccess.canReadAccount(#accountId, authentication)")
public class StatisticsController {

    private final StatisticsService service;

    public StatisticsController(StatisticsService service) {
        this.service = service;
    }

    @GetMapping("/daily")
    @Operation(summary = "Money circulation by days ($group + $dateToString)")
    public List<DailyTurnover> daily(@PathVariable UUID accountId, @RequestParam String currency,
                                     @RequestParam Instant from, @RequestParam Instant to) {
        return service.dailyTurnover(accountId, currency, from, to);
    }

    @GetMapping("/top-counterparties")
    @Operation(summary = "Top counterparties by amount ($group + $sort + $limit)")
    public List<CounterpartyTotal> topCounterparties(@PathVariable UUID accountId, @RequestParam String currency,
                                                     @RequestParam Instant from, @RequestParam Instant to,
                                                     @RequestParam(defaultValue = "DEBIT") Direction direction,
                                                     @RequestParam(defaultValue = "5") int limit) {
        return service.topCounterparties(accountId, currency, from, to, direction, limit);
    }

    @GetMapping("/by-category")
    @Operation(summary = "Structure of operations by category")
    public List<CategoryTotal> byCategory(@PathVariable UUID accountId, @RequestParam String currency,
                                          @RequestParam Instant from, @RequestParam Instant to,
                                          @RequestParam(defaultValue = "DEBIT") Direction direction) {
        return service.byCategory(accountId, currency, from, to, direction);
    }

    @GetMapping("/summary")
    @Operation(summary = "\n" + "Consolidating the statement into a single query ($facet)")
    public StatementSummary summary(@PathVariable UUID accountId, @RequestParam String currency,
                                    @RequestParam Instant from, @RequestParam Instant to) {
        return service.summary(accountId, currency, from, to);
    }
}
