package dev.hookhub.domain;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class SubscriptionRepository {

    private static final RowMapper<Subscription> MAPPER = (rs, rowNum) -> new Subscription(
            rs.getObject("id", UUID.class),
            rs.getString("tenant_id"),
            rs.getString("url"),
            rs.getString("secret"),
            rs.getBoolean("active"),
            rs.getObject("created_at", OffsetDateTime.class).toInstant());

    private final JdbcClient jdbc;

    public SubscriptionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Subscription insert(String tenantId, String url, String secret) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO subscriptions (id, tenant_id, url, secret) VALUES (:id, :tenantId, :url, :secret)")
                .param("id", id)
                .param("tenantId", tenantId)
                .param("url", url)
                .param("secret", secret)
                .update();
        return findById(id).orElseThrow();
    }

    public Optional<Subscription> findById(UUID id) {
        return jdbc.sql("SELECT * FROM subscriptions WHERE id = :id")
                .param("id", id)
                .query(MAPPER)
                .optional();
    }

    public List<Subscription> findActiveByTenant(String tenantId) {
        return jdbc.sql("SELECT * FROM subscriptions WHERE tenant_id = :tenantId AND active ORDER BY created_at")
                .param("tenantId", tenantId)
                .query(MAPPER)
                .list();
    }

    public List<Subscription> findAllByTenant(String tenantId) {
        return jdbc.sql("SELECT * FROM subscriptions WHERE tenant_id = :tenantId ORDER BY created_at")
                .param("tenantId", tenantId)
                .query(MAPPER)
                .list();
    }
}
