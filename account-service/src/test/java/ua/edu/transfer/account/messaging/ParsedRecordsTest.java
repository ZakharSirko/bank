package ua.edu.transfer.account.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** A batch's records are parsed once however often the batch processing asks; a poison record still reports its error. */
class ParsedRecordsTest {

    record Message(String text) {
    }

    private final ObjectMapper mapper = spy(new ObjectMapper());

    @Test
    void eachRecordIsParsedOnce() throws Exception {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("t", 0, 0, "k", "{\"text\":\"hi\"}");
        ParsedRecords<Message> parsed = new ParsedRecords<>(mapper, Message.class);

        assertThat(parsed.get(record)).contains(new Message("hi"));
        assertThat(parsed.get(record)).contains(new Message("hi"));
        assertThat(parsed.require(record)).isEqualTo(new Message("hi"));
        verify(mapper, times(1)).readValue(anyString(), eq(Message.class));
    }

    @Test
    void aPoisonRecordIsEmpty_andRequireThrowsItsParsingError() {
        ConsumerRecord<String, String> poison = new ConsumerRecord<>("t", 0, 1, "k", "{not json");
        ParsedRecords<Message> parsed = new ParsedRecords<>(mapper, Message.class);

        assertThat(parsed.get(poison)).isEmpty();
        assertThatThrownBy(() -> parsed.require(poison)).isInstanceOf(JsonProcessingException.class);
    }
}
