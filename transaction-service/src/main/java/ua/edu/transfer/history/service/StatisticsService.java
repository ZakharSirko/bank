package ua.edu.transfer.history.service;

import ua.edu.transfer.common.web.error.InvalidRequestException;
import org.bson.Document;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.stereotype.Service;
import ua.edu.transfer.history.cache.StatisticsCacheKeys;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.dto.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;


@Service
public class StatisticsService {

    private static final int MAX_TOP = 50;

    private final MongoTemplate mongo;
    private final StatisticsAggregationHelper aggregation;

    public StatisticsService(MongoTemplate mongo) {
        this.mongo = mongo;
        this.aggregation = new StatisticsAggregationHelper(mongo);
    }

    /** Daily turnover (UTC): debit, credit, number of operations. */
    @Cacheable(cacheNames = StatisticsCacheKeys.DAILY, key = "@statisticsCacheKeys.key(#accountId, #currency, #from, #to)")
    public List<DailyTurnover> dailyTurnover(UUID accountId, String currency, Instant from, Instant to) {
        aggregation.validate(currency, from, to);

        List<Document> pipeline = List.of(
                aggregation.match(accountId, currency, from, to, null),
                aggregation.doc("$group", aggregation.doc(
                        "_id", aggregation.doc("$dateToString", aggregation.doc(
                                "format", "%Y-%m-%d", "date", "$bookedAt", "timezone", "UTC")),
                        "debit", aggregation.doc("$sum", aggregation.sumIf(Direction.DEBIT)),
                        "credit", aggregation.doc("$sum", aggregation.sumIf(Direction.CREDIT)),
                        "count", aggregation.doc("$sum", 1))),
                aggregation.doc("$sort", aggregation.doc("_id", 1)));

        List<DailyTurnover> result = new ArrayList<>();
        for (Document document : aggregation.run(pipeline)) {
            result.add(new DailyTurnover(document.getString("_id"),
                    aggregation.money(document.get("debit")), aggregation.money(document.get("credit")),
                    aggregation.count(document)));
        }
        return result;
    }

    /** Top counterparties by amount in the given direction. */
    @Cacheable(cacheNames = StatisticsCacheKeys.TOP_COUNTERPARTIES,
            key = "@statisticsCacheKeys.key(#accountId, #currency, #from, #to, #direction, #limit)")
    public List<CounterpartyTotal> topCounterparties(UUID accountId, String currency, Instant from, Instant to,
                                                     Direction direction, int limit) {
        aggregation.validate(currency, from, to);
        if (limit < 1 || limit > MAX_TOP) {
            throw new InvalidRequestException(
                    "limit must be between 1 and " + MAX_TOP);
        }

        Document matchStage = aggregation.match(accountId, currency, from, to, direction);
        ((Document) matchStage.get("$match")).append("counterparty.iban", aggregation.doc("$ne", null));

        List<Document> pipeline = List.of(
                matchStage,
                aggregation.doc("$group", aggregation.doc(
                        "_id", "$counterparty.iban",
                        "name", aggregation.doc("$first", "$counterparty.name"),
                        "total", aggregation.doc("$sum", "$amount.value"),
                        "count", aggregation.doc("$sum", 1))),
                aggregation.doc("$sort", aggregation.doc("total", -1, "_id", 1)),
                aggregation.doc("$limit", limit));

        List<CounterpartyTotal> result = new ArrayList<>();
        for (Document document : aggregation.run(pipeline)) {
            result.add(new CounterpartyTotal(document.getString("_id"), document.getString("name"),
                    aggregation.money(document.get("total")), aggregation.count(document)));
        }
        return result;
    }

    /** Breakdown of operations by category (default: spending = DEBIT). */
    @Cacheable(cacheNames = StatisticsCacheKeys.BY_CATEGORY,
            key = "@statisticsCacheKeys.key(#accountId, #currency, #from, #to, #direction)")
    public List<CategoryTotal> byCategory(UUID accountId, String currency, Instant from, Instant to,
                                          Direction direction) {
        aggregation.validate(currency, from, to);
        return aggregation.categories(List.of(
                aggregation.match(accountId, currency, from, to, direction),
                aggregation.categoryGroup(),
                aggregation.doc("$sort", aggregation.doc("total", -1, "_id", 1))));
    }

    /** A statement summary in one query: totals, spending breakdown and the largest operations ($facet). */
    @Cacheable(cacheNames = StatisticsCacheKeys.SUMMARY, key = "@statisticsCacheKeys.key(#accountId, #currency, #from, #to)")
    public StatementSummary summary(UUID accountId, String currency, Instant from, Instant to) {
        aggregation.validate(currency, from, to);

        List<Document> pipeline = List.of(
                aggregation.match(accountId, currency, from, to, null),
                aggregation.doc("$facet", aggregation.doc(
                        "totals", List.of(aggregation.doc("$group", aggregation.doc(
                                "_id", null,
                                "debit", aggregation.doc("$sum", aggregation.sumIf(Direction.DEBIT)),
                                "credit", aggregation.doc("$sum", aggregation.sumIf(Direction.CREDIT)),
                                "count", aggregation.doc("$sum", 1)))),
                        "byCategory", List.of(
                                aggregation.doc("$match", aggregation.doc("direction", Direction.DEBIT.name())),
                                aggregation.categoryGroup(),
                                aggregation.doc("$sort", aggregation.doc("total", -1, "_id", 1))),
                        "largest", List.of(
                                aggregation.doc("$sort", aggregation.doc("amount.value", -1, "_id", 1)),
                                aggregation.doc("$limit", 5)))));

        Document facet = aggregation.run(pipeline).stream().findFirst().orElse(new Document());

        BigDecimal debit = BigDecimal.ZERO;
        BigDecimal credit = BigDecimal.ZERO;
        long total = 0;
        List<Document> totals = facet.getList("totals", Document.class, List.of());
        if (!totals.isEmpty()) {
            debit = aggregation.money(totals.get(0).get("debit"));
            credit = aggregation.money(totals.get(0).get("credit"));
            total = aggregation.count(totals.get(0));
        }

        List<CategoryTotal> categories = new ArrayList<>();
        for (Document document : facet.getList("byCategory", Document.class, List.of())) {
            categories.add(aggregation.toCategory(document));
        }

        List<TransactionResponse> largest = new ArrayList<>();
        for (Document document : facet.getList("largest", Document.class, List.of())) {
            largest.add(TransactionMapper.toResponse(
                    mongo.getConverter().read(TransactionRecord.class, document)));
        }

        return new StatementSummary(TransactionMapper.scale(debit), TransactionMapper.scale(credit),
                total, categories, largest);
    }
}
