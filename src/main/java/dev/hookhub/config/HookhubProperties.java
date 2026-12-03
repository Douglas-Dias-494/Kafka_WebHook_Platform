package dev.hookhub.config;

import dev.hookhub.messaging.RetryTier;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configuração tipada do prefixo {@code hookhub.*} (ver application.yml). */
@ConfigurationProperties(prefix = "hookhub")
public record HookhubProperties(Delivery delivery, Http http, Kafka kafka) {

    public record Delivery(int maxAttempts, RetryDelays retryDelays) {}

    public record RetryDelays(Duration fast, Duration medium, Duration slow) {
        public Duration of(RetryTier tier) {
            return switch (tier) {
                case FAST -> fast;
                case MEDIUM -> medium;
                case SLOW -> slow;
            };
        }
    }

    public record Http(Duration connectTimeout, Duration requestTimeout) {}

    public record Kafka(int deliveryConcurrency, int partitions) {}
}
