package ua.edu.transfer.systemtests;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Direct REST calls to the services (no gateway): accounts, deposits, transfers, transfer state. */
final class BankApi {

    static final Set<String> SETTLED = Set.of("COMPLETED", "REJECTED", "FAILED", "ACTION_REQUIRED");

    private final BankStack stack;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();
    final String operator;
    private final String version;

    BankApi(BankStack stack, String version) {
        this.stack = stack;
        this.version = version;
        this.operator = stack.tokens.token(UUID.fromString("33333333-3333-3333-3333-333333333333"), "OPERATOR");
    }

    String client(UUID owner) {
        return stack.tokens.token(owner, "CLIENT");
    }

    UUID openAccount(UUID owner) throws Exception {
        JsonNode body = call("POST", stack.url(stack.account) + "/api/v1/accounts", client(owner),
                Map.of("ownerId", owner.toString(), "currency", "UAH", "name", "system-test"), null, 201);
        return UUID.fromString(body.get("id").asText());
    }

    void deposit(UUID account, String amount) throws Exception {
        call("POST", stack.url(stack.account) + "/api/v1/accounts/" + account + "/deposits", operator,
                Map.of("amount", new BigDecimal(amount), "currency", "UAH", "comment", "system-test"),
                UUID.randomUUID().toString(), 201);
    }

    UUID transfer(UUID initiator, UUID source, UUID destination, String amount) throws Exception {
        JsonNode body = call("POST", stack.url(stack.transfer) + "/api/" + version + "/transfers", client(initiator),
                Map.of("sourceAccountId", source.toString(), "destinationAccountId", destination.toString(),
                        "amount", Map.of("value", new BigDecimal(amount), "currency", "UAH")),
                UUID.randomUUID().toString(), 202);
        return UUID.fromString(body.get("id").asText());
    }

    String status(UUID transfer) throws Exception {
        return call("GET", stack.url(stack.transfer) + "/api/v1/transfers/" + transfer, operator, null, null, 200)
                .get("status").asText();
    }

    /** Waits until every transfer reaches a state that no longer waits for participants; returns the states. */
    Map<UUID, String> awaitSettled(Collection<UUID> transfers, Duration timeout) throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        Map<UUID, String> statuses = new HashMap<>();
        while (true) {
            for (UUID id : transfers) {
                statuses.put(id, status(id));
            }
            if (statuses.values().stream().allMatch(SETTLED::contains) || Instant.now().isAfter(deadline)) {
                return statuses;
            }
            Thread.sleep(500);
        }
    }

    private JsonNode call(String method, String url, String token, Object body, String idempotencyKey, int expected)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + token);
        if (idempotencyKey != null) {
            request.header("Idempotency-Key", idempotencyKey);
        }
        if (body != null) {
            request.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != expected) {
            throw new IllegalStateException(method + " " + url + " -> " + response.statusCode() + ": " + response.body());
        }
        return response.body().isEmpty() ? null : mapper.readTree(response.body());
    }
}
