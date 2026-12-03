package dev.hookhub.messaging;

import dev.hookhub.delivery.DeliveryService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/** Consome a primeira tentativa de cada entrega. */
@Component
public class DeliveryConsumer {

    private final DeliveryService deliveryService;

    public DeliveryConsumer(DeliveryService deliveryService) {
        this.deliveryService = deliveryService;
    }

    @KafkaListener(
            topics = Topics.DELIVERIES,
            groupId = Topics.GROUP_DELIVERY,
            concurrency = "${hookhub.kafka.delivery-concurrency}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        deliveryService.handle(record);
        ack.acknowledge(); // só depois de tratar (sucesso, retry agendado ou DLQ): at-least-once
    }
}
