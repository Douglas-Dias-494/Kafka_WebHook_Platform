package dev.hookhub.config;

import dev.hookhub.messaging.RetryTier;
import dev.hookhub.messaging.Topics;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
public class KafkaConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Cria os tópicos no startup. Em produção isso costuma ser feito por IaC
     * (Terraform/Strimzi), mas para estudo é mais prático deixar a aplicação criar.
     */
    @Bean
    public KafkaAdmin.NewTopics hookhubTopics(HookhubProperties props) {
        int partitions = props.kafka().partitions();
        List<NewTopic> topics = new ArrayList<>();

        topics.add(TopicBuilder.name(Topics.DELIVERIES).partitions(partitions).replicas(1).build());
        for (RetryTier tier : RetryTier.values()) {
            topics.add(TopicBuilder.name(tier.topic()).partitions(partitions).replicas(1).build());
        }
        topics.add(TopicBuilder.name(Topics.DLQ).partitions(3).replicas(1).build());

        return new KafkaAdmin.NewTopics(topics.toArray(NewTopic[]::new));
    }

    /**
     * Rede de segurança para erros inesperados no consumidor (ex.: banco fora do ar,
     * mensagem inválida). Falhas de ENTREGA HTTP não passam por aqui: elas são tratadas
     * pelo fluxo normal de retry (ver DeliveryService). Este handler repete algumas vezes
     * com backoff exponencial e, se ainda falhar, manda a mensagem para a DLQ.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(
                template, (record, ex) -> new TopicPartition(Topics.DLQ, -1));

        var backOff = new ExponentialBackOffWithMaxRetries(5);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(30_000L);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.setCommitRecovered(true); // exige ack-mode manual_immediate
        handler.addNotRetryableExceptions(IllegalArgumentException.class); // mensagem inválida: vai direto para a DLQ
        return handler;
    }
}
