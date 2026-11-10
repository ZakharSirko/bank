package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The records of one received batch parsed once: the batch processing asks for a record's message several times (its
 * shard, its accounts, the up-front locks, the step itself), and JSON parsing is a good part of a consumer's CPU. One
 * instance per batch on the listener thread; the messages are immutable records.
 */
final class ParsedRecords<T> {

    private final ObjectMapper mapper;
    private final Class<T> type;
    private final Map<ConsumerRecord<String, String>, Optional<T>> parsed = new IdentityHashMap<>();

    ParsedRecords(ObjectMapper mapper, Class<T> type) {
        this.mapper = mapper;
        this.type = type;
    }

    /** The message, or empty when the record does not parse (a poison record; {@link #require} gives the error). */
    Optional<T> get(ConsumerRecord<String, String> record) {
        return parsed.computeIfAbsent(record, unparsed -> {
            try {
                return Optional.ofNullable(mapper.readValue(unparsed.value(), type));
            } catch (JsonProcessingException | RuntimeException exception) {
                return Optional.empty();
            }
        });
    }

    /** The message; a record that does not parse throws its parsing error (classified by the error handler). */
    T require(ConsumerRecord<String, String> record) throws JsonProcessingException {
        Optional<T> message = get(record);
        return message.isPresent() ? message.get() : mapper.readValue(record.value(), type);
    }
}
