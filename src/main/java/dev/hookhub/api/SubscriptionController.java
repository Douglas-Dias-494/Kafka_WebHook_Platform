package dev.hookhub.api;

import dev.hookhub.domain.Subscription;
import dev.hookhub.domain.SubscriptionRepository;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import java.net.URI;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class SubscriptionController {

    public record CreateSubscriptionRequest(@NotBlank String tenantId, @NotBlank String url) {}

    /** O secret só é devolvido na criação. */
    public record CreatedSubscription(UUID id, String tenantId, String url, String secret) {}

    public record SubscriptionView(UUID id, String tenantId, String url, boolean active) {}

    private static final SecureRandom RANDOM = new SecureRandom();

    private final SubscriptionRepository subscriptions;

    public SubscriptionController(SubscriptionRepository subscriptions) {
        this.subscriptions = subscriptions;
    }

    @PostMapping("/api/v1/subscriptions")
    @ResponseStatus(HttpStatus.CREATED)
    public CreatedSubscription create(@Valid @RequestBody CreateSubscriptionRequest request) {
        validateUrl(request.url());
        byte[] bytes = new byte[24];
        RANDOM.nextBytes(bytes);
        String secret = "whsec_" + HexFormat.of().formatHex(bytes);

        Subscription saved = subscriptions.insert(request.tenantId(), request.url(), secret);
        return new CreatedSubscription(saved.id(), saved.tenantId(), saved.url(), saved.secret());
    }

    @GetMapping("/api/v1/tenants/{tenantId}/subscriptions")
    public List<SubscriptionView> list(@PathVariable String tenantId) {
        return subscriptions.findAllByTenant(tenantId).stream()
                .map(s -> new SubscriptionView(s.id(), s.tenantId(), s.url(), s.active()))
                .toList();
    }

    private static void validateUrl(String url) {
        try {
            URI uri = URI.create(url);
            String scheme = uri.getScheme();
            if (uri.getHost() == null || !("http".equals(scheme) || "https".equals(scheme))) {
                throw new IllegalArgumentException("url must be http(s) with a host");
            }
            // TODO (exercício de segurança): bloquear IPs privados/loopback e endpoints de metadata
            // da cloud (SSRF). Em dev precisamos liberar localhost por causa do /mock/receiver.
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "invalid url", e);
        }
    }
}
