package ua.edu.transfer.history.service;

import org.bson.Document;
import org.bson.types.Decimal128;
import org.springframework.data.mongodb.core.MongoTemplate;
import ua.edu.transfer.history.domain.Direction;
import ua.edu.transfer.history.domain.TransactionRecord;
import ua.edu.transfer.history.dto.CategoryTotal;
import ua.edu.transfer.history.dto.TransactionMapper;
import ua.edu.transfer.history.exception.InvalidRequestException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.UUID;

public class StatisticsHelpers {


    private final MongoTemplate mongo;

    public StatisticsHelpers(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    public List<CategoryTotal> categories(List<Document> pipeline) {
        List<CategoryTotal> result = new ArrayList<>();
        for (Document d : run(pipeline)) {
            result.add(toCategory(d));
        }
        return result;
    }

    public static CategoryTotal toCategory(Document d) {
        return new CategoryTotal(d.getString("_id"), money(d.get("total")), count(d));
    }

    public static Document categoryGroup() {
        return doc("$group", doc("_id", "$category", "total", doc("$sum", "$amount.value"), "count", doc("$sum", 1)));
    }

    /** Початковий $match: єдиний етап, що використовує індекс (accountId, bookedAt). */
    public static Document match(UUID accountId, String currency, Instant from, Instant to, Direction direction) {
        Document m = new Document("accountId", accountId)
                .append("amount.currency", currency)
                .append("bookedAt", doc("$gte", Date.from(from), "$lt", Date.from(to)));
        if (direction != null) {
            m.append("direction", direction.name());
        }
        return new Document("$match", m);
    }

    /** {$cond: [direction == X, amount.value, 0]} - сума лише по одному напрямку. */
    public static Document sumIf(Direction direction) {
        return doc("$cond", List.of(doc("$eq", List.of("$direction", direction.name())), "$amount.value", 0));
    }

    public List<Document> run(List<Document> pipeline) {
        String collection = mongo.getCollectionName(TransactionRecord.class);
        return mongo.getCollection(collection).aggregate(pipeline).into(new ArrayList<>());
    }

    public static void validate(String currency, Instant from, Instant to) {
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

    /** $sum повертає Decimal128, а якщо всі доданки цілі нулі - int. Приводимо до єдиного BigDecimal. */
    public static BigDecimal money(Object value) {
        BigDecimal result;
        if (value == null) {
            result = BigDecimal.ZERO;
        } else if (value instanceof Decimal128 d) {
            result = d.bigDecimalValue();
        } else {
            result = new BigDecimal(value.toString());
        }
        return TransactionMapper.scale(result);
    }

    private static long count(Document d) {
        return ((Number) d.get("count")).longValue();
    }

    /** Document з пар ключ-значення; на відміну від Map.of допускає null і зберігає порядок. */
    public static Document doc(Object... kv) {
        Document d = new Document();
        for (int i = 0; i < kv.length; i += 2) {
            d.append((String) kv[i], kv[i + 1]);
        }
        return d;
    }

}
