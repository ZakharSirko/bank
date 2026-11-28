package ua.edu.transfer.history.service;

import org.bson.Document;
import org.bson.types.Decimal128;
import org.springframework.data.mongodb.core.MongoTemplate;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.dto.CategoryTotal;
import ua.edu.transfer.history.dto.TransactionMapper;
import ua.edu.transfer.common.web.error.InvalidRequestException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;


final class StatisticsAggregationHelper {

    private final MongoTemplate mongo;

    StatisticsAggregationHelper(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    /** Runs an aggregation pipeline on the transactions collection. */
    List<Document> run(List<Document> pipeline) {
        String collection = mongo.getCollectionName(TransactionRecord.class);
        return mongo.getCollection(collection).aggregate(pipeline).into(new ArrayList<>());
    }

    /** Initial $match: filters by account, currency and time range. */
    Document match(UUID accountId, String currency, Instant from, Instant to, Direction direction) {
        Document match = new Document("accountId", accountId)
                .append("amount.currency", currency)
                .append("bookedAt", doc("$gte", Date.from(from), "$lt", Date.from(to)));
        if (direction != null) {
            match.append("direction", direction.name());
        }
        return new Document("$match", match);
    }

    /** {$cond: [direction == X, amount.value, 0]}: a sum over one direction only. */
    Document sumIf(Direction direction) {
        return doc("$cond", List.of(
                doc("$eq", List.of("$direction", direction.name())),
                "$amount.value", 0));
    }

    Document categoryGroup() {
        return doc("$group", doc(
                "_id", "$category",
                "total", doc("$sum", "$amount.value"),
                "count", doc("$sum", 1)));
    }

    List<CategoryTotal> categories(List<Document> pipeline) {
        List<CategoryTotal> result = new ArrayList<>();
        for (Document document : run(pipeline)) {
            result.add(toCategory(document));
        }
        return result;
    }

    CategoryTotal toCategory(Document document) {
        return new CategoryTotal(document.getString("_id"), money(document.get("total")), count(document));
    }

    void validate(String currency, Instant from, Instant to) {
        if (currency == null || !currency.matches("[A-Z]{3}")) {
            throw new InvalidRequestException("currency is required and must be a 3-letter ISO code");
        }
        if (from == null || to == null) {
            throw new InvalidRequestException("'from' and 'to' are required");
        }
        if (!from.isBefore(to)) {
            throw new InvalidRequestException("'from' must be before 'to'");
        }
    }

    /** Converts $sum results to BigDecimal with the required scale. */
    BigDecimal money(Object value) {
        BigDecimal result;
        if (value == null) {
            result = BigDecimal.ZERO;
        } else if (value instanceof Decimal128 decimal) {
            result = decimal.bigDecimalValue();
        } else {
            result = new BigDecimal(value.toString());
        }
        return TransactionMapper.scale(result);
    }

    long count(Document document) {
        return ((Number) document.get("count")).longValue();
    }

    /** A Document from key-value pairs; unlike Map.of it allows null and keeps the order. */
    Document doc(Object... kv) {
        Document document = new Document();
        for (int index = 0; index < kv.length; index += 2) {
            document.append((String) kv[index], kv[index + 1]);
        }
        return document;
    }
}
