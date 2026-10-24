package ua.edu.transfer.history.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Контракти Kafka-повідомлень: JSON Schema з кореневої теки contracts/kafka (спільні для всіх сервісів).
 * ObjectMapper налаштований як у Spring Boot застосунку: дати ISO-рядками, невідомі поля ігноруються.
 */
final class Contracts {

    static final ObjectMapper MAPPER = Jackson2ObjectMapperBuilder.json()
            .featuresToDisable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();
    static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();
    private static final Path DIR = Path.of("..", "contracts", "kafka");

    private Contracts() {
    }

    static JsonNode document(String name) {
        try {
            return MAPPER.readTree(Files.readString(DIR.resolve(name + ".schema.json")));
        } catch (IOException e) {
            throw new UncheckedIOException("Contract " + name + " not found in " + DIR.toAbsolutePath(), e);
        }
    }

    /** Повідомлення виробника відповідає схемі. */
    static void assertProduces(String name, Object message) {
        JsonSchema schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(document(name));
        JsonNode json = MAPPER.valueToTree(message);
        Set<ValidationMessage> errors = schema.validate(json);
        assertTrue(errors.isEmpty(), name + " violated: " + errors + "\n" + json.toPrettyString());
    }

    /** Приклади зі схеми, десеріалізовані в DTO споживача, проходять його Bean Validation. */
    static <T> List<T> consume(String name, Class<T> type) {
        List<T> result = new ArrayList<>();
        for (JsonNode example : document(name).get("examples")) {
            try {
                T value = MAPPER.treeToValue(example, type);
                Set<ConstraintViolation<T>> violations = VALIDATOR.validate(value);
                assertTrue(violations.isEmpty(), name + " example rejected by " + type.getSimpleName() + ": " + violations);
                result.add(value);
            } catch (IOException e) {
                throw new AssertionError(name + " example cannot be read as " + type.getSimpleName() + ": " + e.getMessage(), e);
            }
        }
        return result;
    }

    static List<String> enumOf(String name, String property) {
        List<String> values = new ArrayList<>();
        document(name).get("properties").get(property).get("enum").forEach(v -> values.add(v.asText()));
        return values;
    }
}
