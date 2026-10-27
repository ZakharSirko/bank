package ua.edu.transfer.account.outbox;

import ua.edu.transfer.common.outbox.OutboxMessage;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEvent implements OutboxMessage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, updatable = false)
    private UUID eventId;

    @Column(name = "aggregate_type", nullable = false, updatable = false)
    private String aggregateType;

    @Column(name = "aggregate_id", nullable = false, updatable = false)
    private String aggregateId;

    @Column(name = "event_type", nullable = false, updatable = false)
    private String eventType;

    @Column(nullable = false, updatable = false)
    private String topic;

    @Column(nullable = false, updatable = false)
    private String payload;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "traceparent", length = 55)
    private String traceparent;

    /** Do not publish before this time (artificial delay of reserve replies); null: at once. */
    @Column(name = "not_before", updatable = false)
    private Instant notBefore;

    protected OutboxEvent() {
    }

    public OutboxEvent(UUID eventId, String aggregateType, String aggregateId, String eventType,
                       String topic, String payload, Instant createdAt) {
        this.eventId = eventId;
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.topic = topic;
        this.payload = payload;
        this.createdAt = createdAt;
    }

    /** W3C traceparent of the span that wrote the event (OutboxTracing); null without tracing. */
    public void setTraceparent(String traceparent) { this.traceparent = traceparent; }

    public String getTraceparent() { return traceparent; }

    public void setNotBefore(Instant notBefore) { this.notBefore = notBefore; }

    public Instant getNotBefore() { return notBefore; }

    public void markPublished(Instant at) { this.publishedAt = at; }

    public Long getId() { return id; }
    public UUID getEventId() { return eventId; }
    public String getAggregateId() { return aggregateId; }
    @Override public String getKey() { return aggregateId; }
    public String getEventType() { return eventType; }
    public String getTopic() { return topic; }
    public String getPayload() { return payload; }
    public Instant getPublishedAt() { return publishedAt; }
}