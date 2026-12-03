package dev.hookhub.delivery;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;

/**
 * Assina o corpo do webhook com HMAC-SHA256 sobre "{timestamp}.{corpo}".
 * O receptor refaz a conta com o secret que ele conhece e compara. Incluir o timestamp
 * na assinatura permite ao receptor rejeitar requisições antigas (proteção contra replay).
 */
@Component
public class SignatureService {

    private static final String ALGORITHM = "HmacSHA256";

    public String sign(String secret, long timestampSeconds, String body) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM));
            byte[] raw = mac.doFinal((timestampSeconds + "." + body).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(raw);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    }

    /** Comparação em tempo constante (evita timing attacks). */
    public boolean verify(String secret, long timestampSeconds, String body, String signature) {
        byte[] expected = sign(secret, timestampSeconds, body).getBytes(StandardCharsets.UTF_8);
        byte[] actual = signature.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expected, actual);
    }
}
