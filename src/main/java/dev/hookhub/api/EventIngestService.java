package dev.hookhub.api;

import com.fasterxml.jackson.databind.JsonNode;
import dev.hookhub.domain.Subscription;
import dev.hookhub.domain.SubscriptionRepository;
import dev.hookhub.messaging.DeliveryPublisher;
import dev.hookhub.messaging.DeliveryTask;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

/**
 * Recebe um evento do cliente e o enfileira (fan-out): uma mensagem Kafka por subscription ativa.
 * Só devolvemos sucesso depois que o broker confirmou TODAS as gravações (acks=all).
 */
@Service
public class EventIngestService {

    public record IngestResult(UUID eventId, int deliveries) {}

    private final SubscriptionRepository subscriptions;
    private final DeliveryPublisher publisher;
    private final Clock clock;

    public EventIngestService(SubscriptionRepository subscriptions, DeliveryPublisher publisher, Clock clock) {
        this.subscriptions = subscriptions;
        this.publisher = publisher;
        this.clock = clock;
    }

    public IngestResult ingest(String tenantId, String type, JsonNode data) {
        List<Subscription> targets = subscriptions.findActiveByTenant(tenantId);
        UUID eventId = UUID.randomUUID();

        List<CompletableFuture<?>> sends = targets.stream()
                .<CompletableFuture<?>>map(sub -> publisher.publish(new DeliveryTask(
                        UUID.randomUUID(), eventId, sub.id(), tenantId, type, data, clock.instant())))
                .toList();

        try {
            CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "interrupted while enqueueing", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "could not enqueue event", e);
        }
        return new IngestResult(eventId, targets.size());
    }
}
