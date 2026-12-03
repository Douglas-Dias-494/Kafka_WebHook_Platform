package dev.hookhub.messaging;

/** Nomes dos tópicos. Constantes porque são usadas em annotations. */
public final class Topics {

    /** Entrada principal. Chave da mensagem = subscriptionId (ver docs/adr/001). */
    public static final String DELIVERIES = "hookhub.deliveries";

    public static final String RETRY_FAST = "hookhub.deliveries.retry.fast";
    public static final String RETRY_MEDIUM = "hookhub.deliveries.retry.medium";
    public static final String RETRY_SLOW = "hookhub.deliveries.retry.slow";

    /** Mensagens que esgotaram as tentativas (ou eram inválidas). */
    public static final String DLQ = "hookhub.deliveries.dlq";

    public static final String GROUP_DELIVERY = "hookhub-delivery";
    public static final String GROUP_RETRY = "hookhub-retry";

    private Topics() {}
}
