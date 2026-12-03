package dev.hookhub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import dev.hookhub.domain.DeliveryAttempt;
import dev.hookhub.domain.DeliveryAttemptRepository;
import dev.hookhub.domain.Outcome;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.ResponseEntity;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Teste ponta a ponta com Kafka e Postgres reais (Testcontainers). Precisa de Docker rodando;
 * sem Docker o teste é PULADO (disabledWithoutDocker), não falha.
 *
 * Cenário: o destino responde 500 nas duas primeiras chamadas e 200 na terceira.
 * Esperado: FAILED_RETRY, FAILED_RETRY, SUCCESS.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "hookhub.delivery.max-attempts=4",
                "hookhub.delivery.retry-delays.fast=1s",
                "hookhub.delivery.retry-delays.medium=1s",
                "hookhub.delivery.retry-delays.slow=1s"
        })
class EndToEndDeliveryTest {

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    private static final AtomicInteger CALLS = new AtomicInteger();
    private static HttpServer receiver;

    @BeforeAll
    static void startReceiver() throws IOException {
        receiver = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        receiver.createContext("/hook", exchange -> {
            int call = CALLS.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(call <= 2 ? 500 : 200, -1);
            exchange.close();
        });
        receiver.start();
    }

    @AfterAll
    static void stopReceiver() {
        if (receiver != null) {
            receiver.stop(0);
        }
    }

    @Autowired
    TestRestTemplate rest;

    @Autowired
    DeliveryAttemptRepository attempts;

    @Test
    @SuppressWarnings("unchecked")
    void retriesUntilTheEndpointRecovers() {
        String url = "http://127.0.0.1:" + receiver.getAddress().getPort() + "/hook";
        rest.postForEntity("/api/v1/subscriptions", Map.of("tenantId", "t1", "url", url), Map.class);

        ResponseEntity<Map> accepted = rest.postForEntity(
                "/api/v1/tenants/t1/events",
                Map.of("type", "order.created", "data", Map.of("orderId", 1)),
                Map.class);

        assertThat(accepted.getStatusCode().value()).isEqualTo(202);
        UUID eventId = UUID.fromString((String) accepted.getBody().get("eventId"));

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(attempts.findByEventId(eventId))
                        .extracting(DeliveryAttempt::outcome)
                        .containsExactly(Outcome.FAILED_RETRY, Outcome.FAILED_RETRY, Outcome.SUCCESS));
    }
}
