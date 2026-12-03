package dev.hookhub.messaging;

import dev.hookhub.config.HookhubProperties;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Decide para onde vai uma mensagem cuja entrega falhou: um tópico de retry (com atraso)
 * ou a DLQ. O envio é SÍNCRONO de propósito: só confirmamos (ack) a mensagem original
 * depois que o destino novo a recebeu; senão uma falha aqui perderia a mensagem.
 */
@Component
public class RetryRouter {

    private static final Logger log = LoggerFactory.getLogger(RetryRouter.class);
    private static final int MAX_ERROR_LENGTH = 500;

    private final KafkaTemplate<String, String> kafka;
    private final HookhubProperties props;
    private final Clock clock;

    public RetryRouter(KafkaTemplate<String, String> kafka, HookhubProperties props, Clock clock) {
        this.kafka = kafka;
        this.props = props;
        this.clock = clock;
    }

    /** @param attempt número da tentativa que acabou de falhar */
    public void scheduleRetry(ConsumerRecord<String, String> original, int attempt, String reason) {
        RetryTier tier = RetryTier.forFailedAttempt(attempt);
        Duration delay = props.delivery().retryDelays().of(tier);
        long notBefore = clock.millis() + delay.toMillis();

        var record = new ProducerRecord<>(tier.topic(), original.key(), original.value());
        HookHeaders.put(record.headers(), HookHeaders.ATTEMPT, String.valueOf(attempt + 1));
        HookHeaders.put(record.headers(), HookHeaders.NOT_BEFORE, String.valueOf(notBefore));
        HookHeaders.put(record.headers(), HookHeaders.LAST_ERROR, truncate(reason));

        send(record);
        log.debug("retry scheduled key={} nextAttempt={} tier={} delay={}", original.key(), attempt + 1, tier, delay);
    }

    public void sendToDlq(ConsumerRecord<String, String> original, int attempt, String reason) {
        var record = new ProducerRecord<>(Topics.DLQ, original.key(), original.value());
        HookHeaders.put(record.headers(), HookHeaders.ATTEMPT, String.valueOf(attempt));
        HookHeaders.put(record.headers(), HookHeaders.LAST_ERROR, truncate(reason));
        HookHeaders.put(record.headers(), HookHeaders.ORIGINAL_TOPIC, original.topic());

        send(record);
        log.warn("sent to DLQ key={} attempts={} reason={}", original.key(), attempt, reason);
    }

    private void send(ProducerRecord<String, String> record) {
        try {
            kafka.send(record).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing to " + record.topic(), e);
        } catch (ExecutionException | TimeoutException e) {
            // Propaga: o error handler do container vai repetir a mensagem original.
            throw new IllegalStateException("could not publish to " + record.topic(), e);
        }
    }

    private static String truncate(String text) {
        if (text == null) return "unknown";
        return text.length() <= MAX_ERROR_LENGTH ? text : text.substring(0, MAX_ERROR_LENGTH);
    }
}
