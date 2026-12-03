package dev.hookhub.messaging;

/**
 * Cada tier é um tópico de retry com atraso (aproximadamente) constante.
 * Como todas as mensagens de um tier esperam o mesmo tempo, a ordem no tópico
 * é também a ordem de vencimento: o consumidor só precisa olhar a cabeça da fila.
 */
public enum RetryTier {
    FAST(Topics.RETRY_FAST),
    MEDIUM(Topics.RETRY_MEDIUM),
    SLOW(Topics.RETRY_SLOW);

    private final String topic;

    RetryTier(String topic) {
        this.topic = topic;
    }

    public String topic() {
        return topic;
    }

    /** Escolhe o tier conforme quantas tentativas já falharam (1 = só a primeira falhou). */
    public static RetryTier forFailedAttempt(int failedAttempt) {
        if (failedAttempt <= 1) return FAST;
        if (failedAttempt == 2) return MEDIUM;
        return SLOW;
    }
}
