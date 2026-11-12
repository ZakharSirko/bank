package ua.edu.transfer.fraud.service;

import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import ua.edu.transfer.fraud.messaging.ChoreographyEvent;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.edu.transfer.fraud.config.TopicProperties;
import ua.edu.transfer.fraud.domain.Decision;
import ua.edu.transfer.fraud.domain.FraudCheck;
import ua.edu.transfer.fraud.messaging.FraudCommand;
import ua.edu.transfer.fraud.messaging.FraudReply;
import ua.edu.transfer.common.messaging.ProcessedMessageStore;
import ua.edu.transfer.fraud.outbox.OutboxService;
import ua.edu.transfer.fraud.repository.BlockedAccountRepository;
import ua.edu.transfer.fraud.repository.FraudCheckRepository;
import ua.edu.transfer.fraud.repository.KnownRecipientStore;
import ua.edu.transfer.fraud.rules.Assessment;
import ua.edu.transfer.fraud.rules.CheckContext;
import ua.edu.transfer.fraud.rules.FraudProperties;
import ua.edu.transfer.fraud.rules.RiskEngine;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Checks a transfer. One transaction: the processed mark, the check row and the reply in the outbox, all or nothing.
 * A redelivered command is not checked again (commandId); a retried one is answered again ({@link #resend}).
 */
@Service
public class FraudCheckService {

    private static final Logger log = LoggerFactory.getLogger(FraudCheckService.class);
    static final String CONSUMER = "fraud-check";

    private final FraudCheckRepository checks;
    /** Replies carry the commandId they answer (app.saga.causation-dedup). */
    private final boolean causationDedup;
    private final BlockedAccountRepository blocklist;
    private final KnownRecipientStore recipients;
    private final ProcessedMessageStore processed;
    private final RiskEngine engine;
    private final OutboxService outbox;
    private final TopicProperties topics;
    private final FraudProperties properties;
    private final Clock clock;
    private final MeterRegistry registry;
    /**
     * A duplicate whose reply went out less than this ago is a redelivery (the reply is on its way); an orchestrator
     * retry comes after its step timeout, so its reply is published again.
     */
    private final Duration resendAfter;

    public FraudCheckService(FraudCheckRepository checks, BlockedAccountRepository blocklist,
                             KnownRecipientStore recipients, ProcessedMessageStore processed, RiskEngine engine,
                             OutboxService outbox, TopicProperties topics, FraudProperties properties, Clock clock,
                             MeterRegistry registry) {
        this(checks, blocklist, recipients, processed, engine, outbox, topics, properties, clock, registry, false,
                Duration.ofSeconds(5));
    }

    @org.springframework.beans.factory.annotation.Autowired
    public FraudCheckService(FraudCheckRepository checks, BlockedAccountRepository blocklist,
                             KnownRecipientStore recipients, ProcessedMessageStore processed, RiskEngine engine,
                             OutboxService outbox, TopicProperties topics, FraudProperties properties, Clock clock,
                             MeterRegistry registry,
                             @org.springframework.beans.factory.annotation.Value("${app.saga.causation-dedup:false}")
                             boolean causationDedup,
                             @org.springframework.beans.factory.annotation.Value("${app.saga.resend-reply-after:5s}")
                             Duration resendAfter) {
        this.causationDedup = causationDedup;
        this.resendAfter = resendAfter;
        this.checks = checks;
        this.blocklist = blocklist;
        this.recipients = recipients;
        this.processed = processed;
        this.engine = engine;
        this.outbox = outbox;
        this.topics = topics;
        this.properties = properties;
        this.clock = clock;
        this.registry = registry;
    }

    /** @return the check result, or empty for a duplicate of an already processed command */
    @Transactional
    public Optional<FraudCheck> check(FraudCommand command) {
        return check(command, false);
    }

    /**
     * @param choreography true for v2: the decision is published as an event on transfer.choreography instead of fraud.events
     */
    @Transactional
    public Optional<FraudCheck> check(FraudCommand command, boolean choreography) {
        if (!processed.markProcessed(CONSUMER, command.commandId())) {
            log.debug("Duplicate command {} for transfer {} skipped", command.commandId(), command.transferId());
            resend(command, choreography);
            return Optional.empty();
        }
        Optional<FraudCheck> earlier = checks.findById(command.transferId());
        if (earlier.isPresent()) { // another command for the same transfer: the decision is already made, repeat it
            reply(command, earlier.get(), choreography);
            return earlier;
        }

        Instant now = clock.instant();
        Instant since = now.minus(properties.rules().velocity().window());
        UUID initiator = command.initiatorKey();
        FraudCheckRepository.RecentWindow recent = checks.recentWindow(initiator, command.amount().currency(), since,
                command.transferId());
        CheckContext context = new CheckContext(command.transferId(), initiator,
                command.sourceAccountId(), command.destinationAccountId(),
                command.amount().value(), command.amount().currency(), now,
                recent.getAttempts(),
                recent.getVolume(),
                recipients.isKnown(initiator, command.destinationAccountId()),
                blocklist.existsById(command.sourceAccountId()),
                blocklist.existsById(command.destinationAccountId()));

        Assessment assessment = engine.assess(context);
        FraudCheck check = checks.save(new FraudCheck(command.transferId(), command.commandId(), initiator,
                command.initiatorId(), command.sourceAccountId(), command.destinationAccountId(),
                command.amount().value(), command.amount().currency(), assessment.score(), assessment.decision(),
                assessment.rulesWithWeights(), now));
        reply(command, check, choreography);
        // bank.fraud.decisions{decision}: share of REVIEW/REJECT; bank.fraud.rule.hits{rule}: which rule fires
        registry.counter("bank.fraud.decisions", "decision", assessment.decision().name()).increment();
        assessment.hits().forEach(hit -> registry.counter("bank.fraud.rule.hits", "rule", hit.code()).increment());
        // approvals at DEBUG; reviews and refusals at INFO
        if (assessment.decision() == Decision.APPROVE) {
            log.debug("Transfer {}: {} score={} rules=[{}]", command.transferId(), assessment.decision(),
                    assessment.score(), assessment.rulesWithWeights());
        } else {
            log.info("Transfer {}: {} score={} rules=[{}]", command.transferId(), assessment.decision(),
                    assessment.score(), assessment.rulesWithWeights());
        }
        return Optional.of(check);
    }

    /**
     * A duplicate command (an orchestrator retry): its reply may have been lost downstream, and without an answer the
     * retry never converges. The original reply is published again when still in the outbox; once purged, the stored
     * decision of the transfer gives the same reply (same event id). A reply still pending or just published is on its
     * way: nothing more is sent.
     */
    private void resend(FraudCommand command, boolean choreography) {
        OutboxService.Presence presence = outbox.republishIfOlder(replyId(command), clock.instant().minus(resendAfter));
        if (presence == OutboxService.Presence.GONE) {
            checks.findById(command.transferId()).ifPresent(check -> reply(command, check, choreography));
        }
    }

    private static UUID replyId(FraudCommand command) {
        return UUID.nameUUIDFromBytes((command.commandId() + ":reply").getBytes(StandardCharsets.UTF_8));
    }

    private void reply(FraudCommand command, FraudCheck check, boolean choreography) {
        Assessment assessment = AssessmentView.of(check);
        UUID eventId = replyId(command);
        if (choreography) {
            ChoreographyEvent event = new ChoreographyEvent(eventId, check.getDecision().eventType(), check.getTransferId(),
                    command.sourceAccountId(), command.destinationAccountId(),
                    new ChoreographyEvent.Money(command.amount().value(), command.amount().currency()),
                    command.initiatorId(), assessment.reason(), clock.instant());
            outbox.enqueue(eventId, topics.choreography(), check.getTransferId().toString(),
                    check.getDecision().eventType(), event);
            return;
        }
        FraudReply payload = new FraudReply(eventId, check.getDecision().eventType(), check.getTransferId(),
                assessment.reason(), check.getDecision().name(), check.getScore(), assessment.codes(), clock.instant(),
                causationDedup ? command.commandId() : null);
        // key = transferId, as in the fraud.events contract
        outbox.enqueue(eventId, topics.fraudEvents(), check.getTransferId().toString(),
                check.getDecision().eventType(), payload);
    }
}
