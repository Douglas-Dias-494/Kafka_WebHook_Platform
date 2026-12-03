package dev.hookhub.messaging;

import dev.hookhub.delivery.DeliveryService;
import java.time.Clock;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consome os tópicos de retry. Cada tier tem seu próprio listener (= sua própria thread)
 * para que a espera do tier lento não bloqueie o tier rápido.
 *
 * <p>Estratégia de atraso: se a mensagem ainda não venceu, fazemos {@code nack(duração)}:
 * o container volta o offset e dorme até o vencimento. É simples e correta, mas bloqueia a
 * thread. Uma evolução possível (exercício) é pausar/retomar a partição em vez de dormir.
 */
@Component
public class RetryConsumer {

    private final DeliveryService deliveryService;
    private final Clock clock;

    public RetryConsumer(DeliveryService deliveryService, Clock clock) {
        this.deliveryService = deliveryService;
        this.clock = clock;
    }

    @KafkaListener(id = "retry-fast", topics = Topics.RETRY_FAST, groupId = Topics.GROUP_RETRY + "-fast")
    public void onFast(ConsumerRecord<String, String> record, Acknowledgment ack) {
        process(record, ack);
    }

    @KafkaListener(id = "retry-medium", topics = Topics.RETRY_MEDIUM, groupId = Topics.GROUP_RETRY + "-medium")
    public void onMedium(ConsumerRecord<String, String> record, Acknowledgment ack) {
        process(record, ack);
    }

    @KafkaListener(id = "retry-slow", topics = Topics.RETRY_SLOW, groupId = Topics.GROUP_RETRY + "-slow")
    public void onSlow(ConsumerRecord<String, String> record, Acknowledgment ack) {
        process(record, ack);
    }

    private void process(ConsumerRecord<String, String> record, Acknowledgment ack) {
        long waitMillis = HookHeaders.getLong(record, HookHeaders.NOT_BEFORE, 0L) - clock.millis();
        if (waitMillis > 0) {
            ack.nack(Duration.ofMillis(waitMillis));
            return;
        }
        deliveryService.handle(record);
        ack.acknowledge();
    }
}
