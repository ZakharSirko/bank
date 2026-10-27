package ua.edu.transfer.common.outbox;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.micrometer.tracing.propagation.Propagator;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

import static org.assertj.core.api.Assertions.assertThat;

/** Trace propagation through the outbox on a real OpenTelemetry SDK (no Spring context, no Kafka). */
class OutboxTracingTest {

    final SdkTracerProvider provider = SdkTracerProvider.builder().build();
    final io.opentelemetry.api.trace.Tracer otel = provider.get("test");
    final OtelTracer tracer = new OtelTracer(otel, new OtelCurrentTraceContext(), event -> { });
    final OtelPropagator propagator = new OtelPropagator(
            ContextPropagators.create(W3CTraceContextPropagator.getInstance()), otel);
    final OutboxTracing tracing = tracing(tracer, propagator);

    static OutboxTracing tracing(Tracer tracer, Propagator propagator) {
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        if (tracer != null) {
            beans.registerSingleton("tracer", tracer);
            beans.registerSingleton("propagator", propagator);
        }
        return new OutboxTracing(beans.getBeanProvider(Tracer.class), beans.getBeanProvider(Propagator.class));
    }

    @AfterEach
    void close() {
        provider.close();
    }

    @Test
    void withoutSpan_orWithoutTracing_nothingIsStored_andPublishStillRuns() {
        assertThat(tracing.currentTraceparent()).isNull();
        assertThat(tracing.inTrace(null, "TransferCompleted", () -> "sent")).isEqualTo("sent");
        assertThat(tracing(null, null).currentTraceparent()).isNull();
        assertThat(tracing(null, null).inTrace("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "x", () -> 1))
                .isEqualTo(1);
    }

    @Test
    void traceparentOfCurrentSpan_isStored_andPublishContinuesThatTrace() {
        Span request = tracer.nextSpan().name("POST /api/v1/transfers").start();
        String traceparent;
        try (Tracer.SpanInScope ignored = tracer.withSpan(request)) {
            traceparent = tracing.currentTraceparent();
        } finally {
            request.end();
        }
        String traceId = request.context().traceId();
        assertThat(traceparent).isEqualTo("00-" + traceId + "-" + request.context().spanId() + "-01");

        // another thread, later: the publisher restores the trace from the stored row
        Span publish = tracing.inTrace(traceparent, "CheckFraud", tracer::currentSpan);

        assertThat(publish.context().traceId()).isEqualTo(traceId);
        assertThat(publish.context().parentId()).isEqualTo(request.context().spanId());
        assertThat(tracer.currentSpan()).isNull(); // scope closed
    }
}
