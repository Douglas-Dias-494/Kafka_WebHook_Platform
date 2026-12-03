package dev.hookhub.api;

import com.fasterxml.jackson.databind.JsonNode;
import dev.hookhub.domain.DeliveryAttempt;
import dev.hookhub.domain.DeliveryAttemptRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {

    public record EventRequest(@NotBlank String type, @NotNull JsonNode data) {}

    public record EventAccepted(UUID eventId, int deliveries) {}

    private final EventIngestService ingestService;
    private final DeliveryAttemptRepository attempts;

    public EventController(EventIngestService ingestService, DeliveryAttemptRepository attempts) {
        this.ingestService = ingestService;
        this.attempts = attempts;
    }

    /** 202 = o evento está durável no Kafka; a entrega acontece de forma assíncrona. */
    @PostMapping("/api/v1/tenants/{tenantId}/events")
    public ResponseEntity<EventAccepted> ingest(@PathVariable String tenantId, @Valid @RequestBody EventRequest request) {
        // TODO (exercício): suportar header Idempotency-Key para o cliente poder reenviar sem duplicar.
        var result = ingestService.ingest(tenantId, request.type(), request.data());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new EventAccepted(result.eventId(), result.deliveries()));
    }

    /** Histórico de tentativas de um evento (útil para depurar e para demos). */
    @GetMapping("/api/v1/events/{eventId}/attempts")
    public List<DeliveryAttempt> attempts(@PathVariable UUID eventId) {
        return attempts.findByEventId(eventId);
    }
}
