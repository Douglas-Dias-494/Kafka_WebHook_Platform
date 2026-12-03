package dev.hookhub.delivery;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hookhub.config.HookhubProperties;
import dev.hookhub.domain.Subscription;
import dev.hookhub.messaging.DeliveryTask;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Component;

/**
 * Faz o POST HTTP para o destino. Não conhece Kafka: recebe uma tarefa e devolve um resultado.
 *
 * <p>Pontos de atenção (candidatos a exercício): redirects estão desligados; falta validar a URL
 * contra SSRF (IPs privados/metadata da cloud); toda resposta não-2xx é tratada como falha
 * "retentável" (na prática, 4xx como 400/404 raramente se resolvem com retry).
 */
@Component
public class WebhookDispatcher {

    /** Corpo enviado ao cliente. */
    public record WebhookPayload(UUID id, String type, Instant createdAt, JsonNode data) {}

    private final HttpClient client;
    private final HookhubProperties props;
    private final SignatureService signer;
    private final ObjectMapper json;
    private final Clock clock;

    public WebhookDispatcher(HookhubProperties props, SignatureService signer, ObjectMapper json, Clock clock) {
        this.props = props;
        this.signer = signer;
        this.json = json;
        this.clock = clock;
        this.client = HttpClient.newBuilder()
                .connectTimeout(props.http().connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public DispatchResult dispatch(Subscription subscription, DeliveryTask task, int attempt) {
        long start = System.nanoTime();
        try {
            String body = json.writeValueAsString(
                    new WebhookPayload(task.eventId(), task.eventType(), task.occurredAt(), task.payload()));
            long timestamp = clock.instant().getEpochSecond();

            HttpRequest request = HttpRequest.newBuilder(URI.create(subscription.url()))
                    .timeout(props.http().requestTimeout())
                    .header("Content-Type", "application/json")
                    .header("User-Agent", "hookhub/0.1")
                    .header("X-Hookhub-Event-Id", task.eventId().toString())
                    // Mesmo deliveryId em todas as tentativas: o receptor usa para deduplicar (idempotência).
                    .header("X-Hookhub-Delivery-Id", task.deliveryId().toString())
                    .header("X-Hookhub-Attempt", String.valueOf(attempt))
                    .header("X-Hookhub-Timestamp", String.valueOf(timestamp))
                    .header("X-Hookhub-Signature", "v1=" + signer.sign(subscription.secret(), timestamp, body))
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();

            HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
            long elapsed = elapsedMillis(start);
            int status = response.statusCode();
            return status >= 200 && status < 300
                    ? DispatchResult.ok(status, elapsed)
                    : DispatchResult.httpFailure(status, elapsed);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return DispatchResult.networkFailure("interrupted", elapsedMillis(start));
        } catch (IOException | IllegalArgumentException e) {
            // IOException: timeout, conexão recusada, DNS. IllegalArgumentException: URL inválida.
            return DispatchResult.networkFailure(e.getClass().getSimpleName() + ": " + e.getMessage(), elapsedMillis(start));
        }
    }

    private static long elapsedMillis(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }
}
