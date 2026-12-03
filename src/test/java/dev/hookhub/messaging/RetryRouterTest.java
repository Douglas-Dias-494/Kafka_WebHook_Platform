package dev.hookhub.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.hookhub.config.HookhubProperties;
import dev.hookhub.config.HookhubProperties.Delivery;
import dev.hookhub.config.HookhubProperties.Http;
import dev.hookhub.config.HookhubProperties.Kafka;
import dev.hookhub.config.HookhubProperties.RetryDelays;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;

class RetryRouterTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private KafkaTemplate<String, String> kafka;
    private RetryRouter router;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        kafka = mock(KafkaTemplate.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        var props = new HookhubProperties(
                new Delivery(5, new RetryDelays(Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(5))),
                new Http(Duration.ofSeconds(3), Duration.ofSeconds(10)),
                new Kafka(3, 6));
        router = new RetryRouter(kafka, props, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void firstFailureGoesToFastTierWithNextAttemptAndNotBefore() {
        router.scheduleRetry(original(), 1, "HTTP 500");

        ProducerRecord<String, String> sent = captureSent();
        assertThat(sent.topic()).isEqualTo(Topics.RETRY_FAST);
        assertThat(sent.key()).isEqualTo("sub-1");
        assertThat(sent.value()).isEqualTo("{\"payload\":true}");
        assertThat(header(sent, HookHeaders.ATTEMPT)).isEqualTo("2");
        assertThat(header(sent, HookHeaders.NOT_BEFORE)).isEqualTo(String.valueOf(NOW.plusSeconds(5).toEpochMilli()));
        assertThat(header(sent, HookHeaders.LAST_ERROR)).isEqualTo("HTTP 500");
    }

    @Test
    void laterFailuresMoveToSlowerTiers() {
        router.scheduleRetry(original(), 2, "x");
        router.scheduleRetry(original(), 3, "x");
        router.scheduleRetry(original(), 4, "x");

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, org.mockito.Mockito.times(3)).send(captor.capture());
        assertThat(captor.getAllValues()).extracting(ProducerRecord::topic)
                .containsExactly(Topics.RETRY_MEDIUM, Topics.RETRY_SLOW, Topics.RETRY_SLOW);
    }

    @Test
    void dlqKeepsOriginalTopicAndLastError() {
        router.sendToDlq(original(), 5, "HTTP 503");

        ProducerRecord<String, String> sent = captureSent();
        assertThat(sent.topic()).isEqualTo(Topics.DLQ);
        assertThat(header(sent, HookHeaders.ATTEMPT)).isEqualTo("5");
        assertThat(header(sent, HookHeaders.ORIGINAL_TOPIC)).isEqualTo(Topics.DELIVERIES);
        assertThat(header(sent, HookHeaders.LAST_ERROR)).isEqualTo("HTTP 503");
    }

    private ConsumerRecord<String, String> original() {
        return new ConsumerRecord<>(Topics.DELIVERIES, 0, 0L, "sub-1", "{\"payload\":true}");
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<String, String> captureSent() {
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        return captor.getValue();
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
