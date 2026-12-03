package dev.hookhub.domain;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryAttemptRepository {

    private static final RowMapper<DeliveryAttempt> MAPPER = (rs, rowNum) -> new DeliveryAttempt(
            rs.getLong("id"),
            rs.getObject("delivery_id", UUID.class),
            rs.getObject("event_id", UUID.class),
            rs.getObject("subscription_id", UUID.class),
            rs.getInt("attempt"),
            Outcome.valueOf(rs.getString("outcome")),
            rs.getObject("http_status", Integer.class),
            rs.getString("error"),
            rs.getLong("duration_ms"),
            rs.getObject("created_at", OffsetDateTime.class).toInstant());

    private final JdbcClient jdbc;

    public DeliveryAttemptRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID deliveryId, UUID eventId, UUID subscriptionId, int attempt,
                       Outcome outcome, Integer httpStatus, String error, long durationMs) {
        jdbc.sql("""
                        INSERT INTO delivery_attempts
                            (delivery_id, event_id, subscription_id, attempt, outcome, http_status, error, duration_ms)
                        VALUES (:deliveryId, :eventId, :subscriptionId, :attempt, :outcome, :httpStatus, :error, :durationMs)
                        """)
                .param("deliveryId", deliveryId)
                .param("eventId", eventId)
                .param("subscriptionId", subscriptionId)
                .param("attempt", attempt)
                .param("outcome", outcome.name())
                .param("httpStatus", httpStatus, java.sql.Types.INTEGER)
                .param("error", error, java.sql.Types.VARCHAR)
                .param("durationMs", durationMs)
                .update();
    }

    public List<DeliveryAttempt> findByEventId(UUID eventId) {
        return jdbc.sql("SELECT * FROM delivery_attempts WHERE event_id = :eventId ORDER BY id")
                .param("eventId", eventId)
                .query(MAPPER)
                .list();
    }
}
