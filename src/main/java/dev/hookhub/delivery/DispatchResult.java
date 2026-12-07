package dev.hookhub.delivery;

/** Resultado de uma chamada HTTP ao destino. {@code httpStatus} é null se nem houve resposta (timeout, DNS...). */
public record DispatchResult(boolean success, Integer httpStatus, String error, long durationMs) {

    public static DispatchResult ok(int status, long durationMs) {
        return new DispatchResult(true, status, null, durationMs);
    }

    public static DispatchResult httpFailure(int status, long durationMs) {
        return new DispatchResult(false, status, "HTTP " + status, durationMs);
    }

    public static DispatchResult networkFailure(String error, long durationMs) {
        return new DispatchResult(false, null, error, durationMs);
    }

    /** Falha que não se resolve tentando de novo. Sem resposta (status null) é sempre retentável. */
    public boolean isPermanentFailure() {
        return httpStatus != null && (httpStatus == 400 || httpStatus == 404 || httpStatus == 410);
    }
}
