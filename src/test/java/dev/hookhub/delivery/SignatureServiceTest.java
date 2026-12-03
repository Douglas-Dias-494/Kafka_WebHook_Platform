package dev.hookhub.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SignatureServiceTest {

    private final SignatureService signer = new SignatureService();

    // Valor de referência calculado de forma independente (Python: hmac.new(secret, "ts.body", sha256).hexdigest())
    private static final String EXPECTED =
            "86748dbec9cc87a9219f8a96632da703271bf5e85aa0afa2b310c37ba059d514";

    @Test
    void signsTimestampAndBodyWithHmacSha256() {
        String signature = signer.sign("whsec_test_secret", 1_700_000_000L, "{\"hello\":\"world\"}");

        assertThat(signature).isEqualTo(EXPECTED);
    }

    @Test
    void verifyAcceptsValidSignatureAndRejectsTampering() {
        String body = "{\"hello\":\"world\"}";

        assertThat(signer.verify("whsec_test_secret", 1_700_000_000L, body, EXPECTED)).isTrue();
        assertThat(signer.verify("outro_secret", 1_700_000_000L, body, EXPECTED)).isFalse();
        assertThat(signer.verify("whsec_test_secret", 1_700_000_001L, body, EXPECTED)).isFalse();
        assertThat(signer.verify("whsec_test_secret", 1_700_000_000L, "{\"hello\":\"mundo\"}", EXPECTED)).isFalse();
    }
}
