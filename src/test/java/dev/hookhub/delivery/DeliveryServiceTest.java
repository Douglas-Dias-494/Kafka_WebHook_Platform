package dev.hookhub.delivery;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hookhub.config.HookhubProperties;
import dev.hookhub.config.HookhubProperties.Delivery;
import dev.hookhub.config.HookhubProperties.Http;
import dev.hookhub.config.HookhubProperties.Kafka;
import dev.hookhub.config.HookhubProperties.RetryDelays;
import dev.hookhub.domain.DeliveryAttemptRepository;
import dev.hookhub.domain.Outcome;
import dev.hookhub.domain.Subscription;
import dev.hookhub.domain.SubscriptionRepository;
import dev.hookhub.messaging.DeliveryTask;
import dev.hookhub.messaging.HookHeaders;
import dev.hookhub.messaging.RetryRouter;
import dev.hookhub.messaging.Topics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Testa as DECISÕES do fluxo (sucesso / retry / DLQ / skip) com tudo ao redor mockado. */
class DeliveryServiceTest {

    private static final int MAX_ATTEMPTS = 3;

    private final ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule());

    private SubscriptionRepository subscriptions;
    private DeliveryAttemptRepository attempts;
    private WebhookDispatcher dispatcher;
    private RetryRouter router;
    private DeliveryService service;

    private final UUID subscriptionId = UUID.randomUUID();
    private final Subscription subscription =
            new Subscription(subscriptionId, "acme", "http://localhost/hook", "whsec_x", true, Instant.now());

    @BeforeEach
    void setUp() {
        subscriptions = mock(SubscriptionRepository.class);
        attempts = mock(DeliveryAttemptRepository.class);
        dispatcher = mock(WebhookDispatcher.class);
        router = mock(RetryRouter.class);

        var props = new HookhubProperties(
                new Delivery(MAX_ATTEMPTS, new RetryDelays(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(3))),
                new Http(Duration.ofSeconds(3), Duration.ofSeconds(10)),
                new Kafka(1, 1));
        service = new DeliveryService(subscriptions, attempts, dispatcher, router, json, props, new SimpleMeterRegistry());

        when(subscriptions.findById(subscriptionId)).thenReturn(Optional.of(subscription));
    }

    @Test
    void successIsRecordedAndNothingIsRouted() throws Exception {
        when(dispatcher.dispatch(any(), any(), anyInt())).thenReturn(DispatchResult.ok(200, 12));

        service.handle(record(1));

        verify(attempts).insert(any(), any(), eq(subscriptionId), eq(1), eq(Outcome.SUCCESS), eq(200), isNull(), anyLong());
        verifyNoInteractions(router);
    }

    @Test
    void failureBeforeLimitSchedulesRetry() throws Exception {
        when(dispatcher.dispatch(any(), any(), anyInt())).thenReturn(DispatchResult.httpFailure(500, 8));
        var rec = record(1);

        service.handle(rec);

        verify(attempts).insert(any(), any(), eq(subscriptionId), eq(1), eq(Outcome.FAILED_RETRY), eq(500), eq("HTTP 500"), anyLong());
        verify(router).scheduleRetry(rec, 1, "HTTP 500");
        verify(router, never()).sendToDlq(any(), anyInt(), any());
    }

    @Test
    void failureOnLastAttemptGoesToDlq() throws Exception {
        when(dispatcher.dispatch(any(), any(), anyInt())).thenReturn(DispatchResult.networkFailure("HttpTimeoutException", 10_000));
        var rec = record(MAX_ATTEMPTS);

        service.handle(rec);

        verify(attempts).insert(any(), any(), eq(subscriptionId), eq(MAX_ATTEMPTS), eq(Outcome.FAILED_DLQ), isNull(), eq("HttpTimeoutException"), anyLong());
        verify(router).sendToDlq(rec, MAX_ATTEMPTS, "HttpTimeoutException");
        verify(router, never()).scheduleRetry(any(), anyInt(), any());
    }

    @Test
    void inactiveOrMissingSubscriptionIsSkippedWithoutCallingTheEndpoint() throws Exception {
        when(subscriptions.findById(subscriptionId)).thenReturn(Optional.empty());

        service.handle(record(1));

        verify(attempts).insert(any(), any(), eq(subscriptionId), eq(1), eq(Outcome.SKIPPED), isNull(), any(), anyLong());
        verifyNoInteractions(dispatcher, router);
    }

    @Test
    void failureWith404ErrorGoesDirectlyToDlq() throws Exception {
        // Dado
        when(dispatcher.dispatch(any(), any(), anyInt())).thenReturn(DispatchResult.httpFailure(404, 8));
        var rec = record(1);

        // Quando
        service.handle(rec);

        // Então
        verify(attempts).insert(any(), any(), eq(subscriptionId), eq(1), eq(Outcome.FAILED_DLQ), eq(404), eq("HTTP 404"), anyLong());
        verify(router).sendToDlq(rec, 1, "HTTP 404");
        verify(router, never()).scheduleRetry(any(), anyInt(), any());
    }

    private ConsumerRecord<String, String> record(int attempt) throws Exception {
        ObjectNode payload = json.createObjectNode().put("orderId", 42);
        var task = new DeliveryTask(UUID.randomUUID(), UUID.randomUUID(), subscriptionId, "acme", "order.created", payload, Instant.now());
        var rec = new ConsumerRecord<>(Topics.DELIVERIES, 0, 0L, subscriptionId.toString(), json.writeValueAsString(task));
        rec.headers().add(HookHeaders.ATTEMPT, String.valueOf(attempt).getBytes(StandardCharsets.UTF_8));
        return rec;
    }
}
