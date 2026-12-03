package dev.hookhub.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/** Publica tarefas de entrega na primeira tentativa. */
@Component
public class DeliveryPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;

    public DeliveryPublisher(KafkaTemplate<String, String> kafka, ObjectMapper json) {
        this.kafka = kafka;
        this.json = json;
    }

    /** A chave é o subscriptionId: mesma subscription => mesma partição => ordem preservada (no caminho feliz). */
    public CompletableFuture<SendResult<String, String>> publish(DeliveryTask task) {
        String value;
        try {
            value = json.writeValueAsString(task);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("could not serialize delivery task", e);
        }
        var record = new ProducerRecord<String, String>(
                Topics.DELIVERIES, task.subscriptionId().toString(), value);
        HookHeaders.put(record.headers(), HookHeaders.ATTEMPT, "1");
        return kafka.send(record);
    }
}
