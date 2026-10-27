package ua.edu.transfer.common.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Keeps a trace unbroken across the outbox. Messages are published by another thread, so without this every Kafka
 * message would start a new trace.
 * <ul>
 *   <li>On write, the W3C traceparent of the current span (HTTP request or message handling) is stored with the row.</li>
 *   <li>On publish, it becomes the parent of an "outbox publish" span; inside it the KafkaTemplate observation creates
 *       the send span and puts traceparent into the record headers, where the consumer's listener continues the trace.</li>
 * </ul>
 * Both methods are no-ops without tracing (tests, tracing disabled).
 */
@Component
public class OutboxTracing {

    static final String TRACEPARENT = "traceparent";

    private final ObjectProvider<Tracer> tracer;
    private final ObjectProvider<Propagator> propagator;

    public OutboxTracing(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /** @return traceparent of the current span, or null when there is none */
    public String currentTraceparent() {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        TraceContext context = t == null ? null : t.currentTraceContext().context();
        if (p == null || context == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        p.inject(context, carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    /** Runs the publish in a span that continues the stored trace; without a traceparent it just runs it. */
    public <T> T inTrace(String traceparent, String eventType, Supplier<T> publish) {
        Tracer t = tracer.getIfAvailable();
        Propagator p = propagator.getIfAvailable();
        if (traceparent == null || t == null || p == null) {
            return publish.get();
        }
        Span span = p.extract(Map.of(TRACEPARENT, traceparent), Map::get)
                .name("outbox publish " + eventType)
                .kind(Span.Kind.PRODUCER)
                .start();
        try (Tracer.SpanInScope ignored = t.withSpan(span)) {
            return publish.get();
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
