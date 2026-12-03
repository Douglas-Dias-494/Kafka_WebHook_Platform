package dev.hookhub.dev;

import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Destino de mentira para testar falhas sem depender de serviços externos. Exemplos de URL:
 * <pre>
 *   /mock/receiver                      sempre 200
 *   /mock/receiver?status=503           sempre 503
 *   /mock/receiver?failRate=0.7         70% das chamadas dão 500
 *   /mock/receiver?delayMs=15000        demora 15s (estoura o request-timeout)
 * </pre>
 * Desligue com {@code hookhub.mock-receiver.enabled=false}.
 */
@RestController
@ConditionalOnProperty(name = "hookhub.mock-receiver.enabled", havingValue = "true")
public class MockReceiverController {

    private static final Logger log = LoggerFactory.getLogger(MockReceiverController.class);

    @PostMapping("/mock/receiver")
    public ResponseEntity<Void> receive(
            @RequestParam(defaultValue = "200") int status,
            @RequestParam(defaultValue = "0") double failRate,
            @RequestParam(defaultValue = "0") long delayMs,
            @RequestHeader(value = "X-Hookhub-Delivery-Id", required = false) String deliveryId,
            @RequestHeader(value = "X-Hookhub-Attempt", required = false) String attempt,
            @RequestHeader(value = "X-Hookhub-Signature", required = false) String signature,
            @RequestBody String body) throws InterruptedException {

        if (delayMs > 0) {
            Thread.sleep(delayMs);
        }
        boolean forcedFailure = failRate > 0 && ThreadLocalRandom.current().nextDouble() < failRate;
        int responseStatus = forcedFailure ? 500 : status;

        log.info("[mock-receiver] delivery={} attempt={} signature={} -> {}", deliveryId, attempt, signature, responseStatus);
        return ResponseEntity.status(responseStatus).build();
    }
}
