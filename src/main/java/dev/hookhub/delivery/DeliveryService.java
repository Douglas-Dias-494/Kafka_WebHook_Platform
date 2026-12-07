package dev.hookhub.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hookhub.config.HookhubProperties;
import dev.hookhub.domain.DeliveryAttemptRepository;
import dev.hookhub.domain.Outcome;
import dev.hookhub.domain.Subscription;
import dev.hookhub.domain.SubscriptionRepository;
import dev.hookhub.messaging.DeliveryTask;
import dev.hookhub.messaging.HookHeaders;
import dev.hookhub.messaging.RetryRouter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Coração do fluxo: processa UMA mensagem de entrega (primeira tentativa ou retry).
 *
 * <p>Garantia: at-least-once. Se a aplicação cair depois do HTTP 2xx e antes do ack do offset,
 * a entrega acontece de novo. Por isso o receptor deve deduplicar por X-Hookhub-Delivery-Id.
 */
@Service
public class DeliveryService {

    private static final Logger log = LoggerFactory.getLogger(DeliveryService.class);

    private final SubscriptionRepository subscriptions;
    private final DeliveryAttemptRepository attempts;
    private final WebhookDispatcher dispatcher;
    private final RetryRouter retryRouter;
    private final ObjectMapper json;
    private final HookhubProperties props;
    private final MeterRegistry metrics;

    public DeliveryService(SubscriptionRepository subscriptions,
                           DeliveryAttemptRepository attempts,
                           WebhookDispatcher dispatcher,
                           RetryRouter retryRouter,
                           ObjectMapper json,
                           HookhubProperties props,
                           MeterRegistry metrics) {
        this.subscriptions = subscriptions;
        this.attempts = attempts;
        this.dispatcher = dispatcher;
        this.retryRouter = retryRouter;
        this.json = json;
        this.props = props;
        this.metrics = metrics;
    }

    public void handle(ConsumerRecord<String, String> rec) {
        DeliveryTask task = parse(rec.value());
        int attempt = HookHeaders.getInt(rec, HookHeaders.ATTEMPT, 1);

        Subscription subscription = subscriptions.findById(task.subscriptionId())
                .filter(Subscription::active)
                .orElse(null);
        if (subscription == null) {
            audit(task, attempt, Outcome.SKIPPED, null, "subscription not found or inactive", 0);
            return;
        }

        DispatchResult result = dispatcher.dispatch(subscription, task, attempt);

        if (result.success()) {
            audit(task, attempt, Outcome.SUCCESS, result.httpStatus(), null, result.durationMs());
            return;
        }

        // DLQ por dois motivos: o erro é permanente (ADR 003) ou as tentativas acabaram.
        if (result.isPermanentFailure() || attempt >= props.delivery().maxAttempts()) {
            audit(task, attempt, Outcome.FAILED_DLQ, result.httpStatus(), result.error(), result.durationMs());
            retryRouter.sendToDlq(rec, attempt, result.error());
        } else {
            audit(task, attempt, Outcome.FAILED_RETRY, result.httpStatus(), result.error(), result.durationMs());
            retryRouter.scheduleRetry(rec, attempt, result.error());
        }
    }

    private DeliveryTask parse(String value) {
        try {
            return json.readValue(value, DeliveryTask.class);
        } catch (JsonProcessingException e) {
            // IllegalArgumentException é "não retentável" no error handler: vai direto para a DLQ.
            throw new IllegalArgumentException("invalid delivery task", e);
        }
    }

    private void audit(DeliveryTask task, int attempt, Outcome outcome, Integer httpStatus, String error, long durationMs) {
        attempts.insert(task.deliveryId(), task.eventId(), task.subscriptionId(), attempt, outcome, httpStatus, error, durationMs);
        metrics.counter("hookhub.delivery.attempts", "outcome", outcome.name()).increment();
        log.debug("delivery={} attempt={} outcome={} status={} error={}",
                task.deliveryId(), attempt, outcome, httpStatus, error);
    }
}
