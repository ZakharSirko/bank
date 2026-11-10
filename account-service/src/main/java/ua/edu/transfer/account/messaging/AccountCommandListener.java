package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ua.edu.transfer.common.messaging.KafkaBatchConfig;
import ua.edu.transfer.account.saga.AccountCommand;
import ua.edu.transfer.account.saga.AccountCommandHandler;
import ua.edu.transfer.account.saga.BatchRowLocks;
import ua.edu.transfer.account.saga.CommandResult;
import ua.edu.transfer.account.saga.CommandRouting;
import ua.edu.transfer.account.saga.CrossShardCredit;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Saga command consumer, at-least-once: batch offsets commit after the method returns, and redelivery is safe because of
 * processed_messages (deduplication by commandId). A batch (up to max-poll-records) is one transaction
 * ({@link BatchProcessing}) with its accounts and reservations locked up front.
 */
@Component
public class AccountCommandListener {

    private static final Logger log = LoggerFactory.getLogger(AccountCommandListener.class);

    private final AccountCommandHandler handler;
    private final ObjectMapper mapper;
    private final Validator validator;
    private final BatchProcessing batch;
    private final BatchRowLocks locks;
    private final CommandRouting routing;
    private final CrossShardCredit crossShardCredit;

    public AccountCommandListener(AccountCommandHandler handler, ObjectMapper mapper, Validator validator,
                                  BatchProcessing batch, BatchRowLocks locks, CommandRouting routing,
                                  CrossShardCredit crossShardCredit) {
        this.handler = handler;
        this.mapper = mapper;
        this.validator = validator;
        this.batch = batch;
        this.locks = locks;
        this.routing = routing;
        this.crossShardCredit = crossShardCredit;
    }

    @KafkaListener(topics = "${app.kafka.topics.account-commands}", containerFactory = KafkaBatchConfig.BATCH_FACTORY,
            autoStartup = "${app.kafka.saga-listener.enabled:true}")
    public void onCommands(List<ConsumerRecord<String, String>> records) {
        batch.process(records, this::shardOf, this::accountsOf, this::lockRows, this::onCommand, this::onCrossShardCredits,
                claimWithSenderGroup);
    }

    /** The shard the command runs in (sharding); shard 0 for a record that does not parse (it is rejected there). */
    int shardOf(ConsumerRecord<String, String> record) {
        try {
            return routing.shardOf(mapper.readValue(record.value(), AccountCommand.class));
        } catch (JsonProcessingException | RuntimeException exception) {
            return 0;
        }
    }

    /** Accounts the record will lock (sub-batch budget); empty for a record that does not parse. */
    Collection<UUID> accountsOf(ConsumerRecord<String, String> record) {
        try {
            return locks.accountsOf(mapper.readValue(record.value(), AccountCommand.class));
        } catch (JsonProcessingException | RuntimeException exception) {
            return List.of();
        }
    }

    /** Rows of all commands in the batch, up front; unparseable records are skipped here (onCommand rejects them). */
    void lockRows(List<ConsumerRecord<String, String>> records) {
        List<AccountCommand> commands = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            try {
                commands.add(mapper.readValue(record.value(), AccountCommand.class));
            } catch (JsonProcessingException | RuntimeException exception) {
                // poison record: the batch rolls back on it and is retried record by record
            }
        }
        locks.lockFor(commands);
    }

    /** The claim of a cross-shard credit commits with the batch's transaction of the sender's shard, if any. */
    private final BatchProcessing.MultiShardFirstStep claimWithSenderGroup = new BatchProcessing.MultiShardFirstStep() {
        @Override
        public int shardOf(ConsumerRecord<String, String> record) {
            try {
                return routing.senderShardOf(mapper.readValue(record.value(), AccountCommand.class));
            } catch (JsonProcessingException | RuntimeException exception) {
                return BatchProcessing.MULTI_SHARD;
            }
        }

        @Override
        public boolean run(ConsumerRecord<String, String> record) throws JsonProcessingException {
            AccountCommand command = mapper.readValue(record.value(), AccountCommand.class);
            return validator.validate(command).isEmpty()
                    && crossShardCredit.claimInTransaction(command, AccountCommandHandler.Channel.ORCHESTRATION);
        }
    };

    /** Credits of the batch whose beneficiary is in another shard than the sender, together (sharding). */
    void onCrossShardCredits(List<ConsumerRecord<String, String>> records, List<Boolean> claimed)
            throws JsonProcessingException {
        List<AccountCommand> credits = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            AccountCommand command = mapper.readValue(record.value(), AccountCommand.class);
            Set<ConstraintViolation<AccountCommand>> violations = validator.validate(command);
            if (!violations.isEmpty()) {
                throw new ConstraintViolationException(violations); // the group falls back to one by one
            }
            credits.add(command);
        }
        crossShardCredit.creditAll(credits, AccountCommandHandler.Channel.ORCHESTRATION, claimed);
    }

    void onCommand(ConsumerRecord<String, String> record) throws JsonProcessingException {
        AccountCommand command = mapper.readValue(record.value(), AccountCommand.class);

        Set<ConstraintViolation<AccountCommand>> violations = validator.validate(command);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations); // poison message -> straight to the DLT
        }

        CommandResult result = routing.crossShard(command)
                ? crossShardCredit.credit(command, AccountCommandHandler.Channel.ORCHESTRATION)
                : handler.handle(command);
        log.debug("{} {} (partition={}, offset={}) -> {}", command.commandType(), command.commandId(),
                record.partition(), record.offset(), result);
    }
}
