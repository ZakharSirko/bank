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
        Tracer currentTracer = tracer.getIfAvailable();
        Propagator currentPropagator = propagator.getIfAvailable();
        TraceContext context = currentTracer == null ? null : currentTracer.currentTraceContext().context();
        if (currentPropagator == null || context == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        currentPropagator.inject(context, carrier, Map::put);
        return carrier.get(TRACEPARENT);
    }

    /** Runs the publish in a span that continues the stored trace; without a traceparent it just runs it. */
    public <T> T inTrace(String traceparent, String eventType, Supplier<T> publish) {
        Tracer currentTracer = tracer.getIfAvailable();
        Propagator currentPropagator = propagator.getIfAvailable();
        if (traceparent == null || currentTracer == null || currentPropagator == null) {
            return publish.get();
        }
        Span span = currentPropagator.extract(Map.of(TRACEPARENT, traceparent), Map::get)
                .name("outbox publish " + eventType)
                .kind(Span.Kind.PRODUCER)
                .start();
        try (Tracer.SpanInScope ignored = currentTracer.withSpan(span)) {
            return publish.get();
        } catch (RuntimeException exception) {
            span.error(exception);
            throw exception;
        } finally {
            span.end();
        }
    }
}
