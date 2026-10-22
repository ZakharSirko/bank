package ua.edu.transfer.history.config;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.stereotype.Component;
import ua.edu.transfer.history.domain.TransactionRecord;


@Component
public class MongoIndexInitializer {

    public static final String UNIQUE_EVENT_ID = "ux_event_id";
    public static final String ACCOUNT_BOOKED_AT = "ix_account_booked_at";
    public static final String ACCOUNT_CATEGORY_BOOKED_AT = "ix_account_category_booked_at";
    public static final String TRANSFER_ID = "ix_transfer_id";

    private final MongoTemplate mongo;

    public MongoIndexInitializer(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void createIndexes() {
        var ops = mongo.indexOps(TransactionRecord.class);

        // DuplicateKeyException.
        ops.ensureIndex(new Index().on("eventId", Sort.Direction.ASC).unique().named(UNIQUE_EVENT_ID));

        //Statement: filter by account + time range + time-based sorting without a separate sort stage.
        ops.ensureIndex(new Index().on("accountId", Sort.Direction.ASC)
                .on("bookedAt", Sort.Direction.DESC).named(ACCOUNT_BOOKED_AT));

        //Category-based statement and aggregation of expenses by category.
        ops.ensureIndex(new Index().on("accountId", Sort.Direction.ASC)
                .on("category", Sort.Direction.ASC)
                .on("bookedAt", Sort.Direction.DESC).named(ACCOUNT_CATEGORY_BOOKED_AT));

        //Search for all accounting entries associated with a single transfer.
        ops.ensureIndex(new Index().on("transferId", Sort.Direction.ASC).named(TRANSFER_ID));
    }
}
