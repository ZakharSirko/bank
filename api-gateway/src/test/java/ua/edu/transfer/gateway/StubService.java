package ua.edu.transfer.gateway;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.function.Function;

/** A service stub behind the gateway (the JDK's built-in HTTP server): records requests, answers per scenario. */
public final class StubService {

    public record Recorded(String method, String path, Headers headers) {
        public String header(String name) {
            return headers.getFirst(name);
        }
    }

    public record Reply(int status, String body, long delayMs) {
        public static Reply ok(String body) {
            return new Reply(200, body, 0);
        }
    }

    private final String name;
    private final HttpServer server;
    private final List<Recorded> requests = new CopyOnWriteArrayList<>();
    private volatile Function<Recorded, Reply> behaviour;

    private StubService(String name) throws IOException {
        this.name = name;
        this.behaviour = request -> Reply.ok("{\"service\":\"" + name + "\"}");
        this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/", exchange -> {
            Headers copy = new Headers();
            copy.putAll(exchange.getRequestHeaders());
            Recorded recorded = new Recorded(exchange.getRequestMethod(), exchange.getRequestURI().toString(), copy);
            requests.add(recorded);
            Reply reply = behaviour.apply(recorded);
            if (reply.delayMs() > 0) {
                try {
                    Thread.sleep(reply.delayMs());
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            String requestId = exchange.getRequestHeaders().getFirst("X-Request-Id");
            if (requestId != null) { // like the real services: echo the request id in the response
                exchange.getResponseHeaders().set("X-Request-Id", requestId);
            }
            exchange.sendResponseHeaders(reply.status(), body.length == 0 ? -1 : body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            } catch (IOException ignored) {
                // the client (gateway) has already given up on a timeout
            }
        });
        server.start();
    }

    public static StubService start(String name) {
        try {
            return new StubService(name);
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }

    public URI uri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    public String name() {
        return name;
    }

    public List<Recorded> requests() {
        return requests;
    }

    public Recorded last() {
        return requests.get(requests.size() - 1);
    }

    public void respond(Function<Recorded, Reply> behaviour) {
        this.behaviour = behaviour;
    }

    public void reset() {
        requests.clear();
        behaviour = request -> Reply.ok("{\"service\":\"" + name + "\"}");
    }
}
