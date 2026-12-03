package dev.hookhub.domain;

/** Resultado de UMA tentativa de entrega. */
public enum Outcome {
    /** Destino respondeu 2xx. */
    SUCCESS,
    /** Falhou e um retry foi agendado. */
    FAILED_RETRY,
    /** Falhou e esgotou as tentativas: foi para a DLQ. */
    FAILED_DLQ,
    /** Subscription removida/desativada: nada a entregar. */
    SKIPPED
}
