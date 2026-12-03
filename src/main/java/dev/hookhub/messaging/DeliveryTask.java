package dev.hookhub.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.UUID;

/**
 * Mensagem publicada em {@link Topics#DELIVERIES}: "entregar este evento a esta subscription".
 * Uma por (evento x subscription). O destino (URL/secret) é lido do banco na hora da entrega,
 * assim uma subscription desativada deixa de receber mesmo com mensagens já na fila.
 */
public record DeliveryTask(
        UUID deliveryId,
        UUID eventId,
        UUID subscriptionId,
        String tenantId,
        String eventType,
        JsonNode payload,
        Instant occurredAt) {}
