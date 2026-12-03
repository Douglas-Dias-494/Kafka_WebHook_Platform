package dev.hookhub.domain;

import java.time.Instant;
import java.util.UUID;

public record DeliveryAttempt(
        long id,
        UUID deliveryId,
        UUID eventId,
        UUID subscriptionId,
        int attempt,
        Outcome outcome,
        Integer httpStatus,
        String error,
        long durationMs,
        Instant createdAt) {}
