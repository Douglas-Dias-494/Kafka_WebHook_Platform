package dev.hookhub.domain;

import java.time.Instant;
import java.util.UUID;

public record Subscription(
        UUID id,
        String tenantId,
        String url,
        String secret,
        boolean active,
        Instant createdAt) {}
