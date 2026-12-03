package dev.hookhub.messaging;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/** Headers Kafka usados pelo fluxo de entrega. Valores em texto para facilitar a leitura no Kafka UI. */
public final class HookHeaders {

    /** Número da tentativa que esta mensagem representa (1 = primeira). */
    public static final String ATTEMPT = "x-attempt";
    /** Epoch millis a partir do qual o retry pode ser executado. */
    public static final String NOT_BEFORE = "x-not-before";
    public static final String LAST_ERROR = "x-last-error";
    public static final String ORIGINAL_TOPIC = "x-original-topic";

    private HookHeaders() {}

    public static String get(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    public static int getInt(ConsumerRecord<?, ?> record, String name, int defaultValue) {
        String value = get(record, name);
        if (value == null) return defaultValue;
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public static long getLong(ConsumerRecord<?, ?> record, String name, long defaultValue) {
        String value = get(record, name);
        if (value == null) return defaultValue;
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public static void put(Headers headers, String name, String value) {
        headers.remove(name);
        headers.add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
