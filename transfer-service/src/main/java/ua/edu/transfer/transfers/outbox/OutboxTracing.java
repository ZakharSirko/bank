package ua.edu.transfer.transfers.outbox;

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
 * Trace крізь transactional outbox. Повідомлення публікує окремий потік (polling publisher), тож без цього trace
 * обривався б на записі в outbox, і кожне Kafka-повідомлення починало б новий trace.
 * <ul>
 *   <li>При записі в outbox зберігається W3C traceparent поточного span-а (HTTP-запиту або обробки повідомлення).</li>
 *   <li>При публікації він стає батьківським для span-а «outbox publish»; усередині нього KafkaTemplate (observation)
 *       створює span відправки і сам кладе traceparent у заголовки запису, а listener одержувача продовжує trace.</li>
 * </ul>
 * Без трасування (тести, вимкнене tracing) обидва методи нічого не додають.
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

    /** @return traceparent поточного span-а або null, якщо span-а немає */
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

    /** Виконує публікацію в span-і, що продовжує збережений trace; без traceparent - просто виконує. */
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
