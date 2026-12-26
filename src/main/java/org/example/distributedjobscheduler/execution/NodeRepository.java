package org.example.distributedjobscheduler.execution;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class NodeRepository {

    private final JdbcClient jdbc;

    NodeRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Registers the node, or records that it is still alive. */
    void heartbeat(String nodeId) {
        jdbc.sql("""
                        INSERT INTO nodes (id) VALUES (:id)
                        ON CONFLICT (id) DO UPDATE SET last_heartbeat_at = now(), stopped_at = NULL
                        """)
                .param("id", nodeId)
                .update();
    }

    void markStopped(String nodeId) {
        jdbc.sql("UPDATE nodes SET stopped_at = now() WHERE id = :id").param("id", nodeId).update();
    }

    /** Every start registers a new node, so old entries have to be removed. */
    void deleteUnseenForAWeek() {
        jdbc.sql("DELETE FROM nodes WHERE last_heartbeat_at < now() - interval '7 days'").update();
    }

    List<Node> list(Duration leaseDuration) {
        return jdbc.sql("""
                        SELECT *, CASE
                            WHEN stopped_at IS NOT NULL THEN 'STOPPED'
                            WHEN last_heartbeat_at < now() - :leaseMillis * interval '1 millisecond' THEN 'DEAD'
                            ELSE 'ALIVE' END AS status
                        FROM nodes ORDER BY started_at DESC, id
                        """)
                .param("leaseMillis", leaseDuration.toMillis())
                .query((rs, rowNum) -> {
                    OffsetDateTime stoppedAt = rs.getObject("stopped_at", OffsetDateTime.class);
                    return new Node(
                            rs.getString("id"),
                            Node.Status.valueOf(rs.getString("status")),
                            rs.getObject("started_at", OffsetDateTime.class).toInstant(),
                            rs.getObject("last_heartbeat_at", OffsetDateTime.class).toInstant(),
                            stoppedAt == null ? null : stoppedAt.toInstant());
                })
                .list();
    }

}
