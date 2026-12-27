package org.example.distributedjobscheduler.limit;

import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class LimitRepository {

    private final JdbcClient jdbc;

    LimitRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void save(LimitScope scope, String name, int maxRunning) {
        jdbc.sql("""
                        INSERT INTO concurrency_limits (scope, name, max_running) VALUES (:scope, :name, :maxRunning)
                        ON CONFLICT (scope, name) DO UPDATE SET max_running = excluded.max_running
                        """)
                .param("scope", scope.name())
                .param("name", name)
                .param("maxRunning", maxRunning)
                .update();
    }

    boolean delete(LimitScope scope, String name) {
        return jdbc.sql("DELETE FROM concurrency_limits WHERE scope = :scope AND name = :name")
                .param("scope", scope.name())
                .param("name", name)
                .update() == 1;
    }

    public List<ConcurrencyLimit> list() {
        return jdbc.sql("""
                        SELECT scope, name, max_running, (
                            SELECT count(*) FROM jobs
                            WHERE status = 'RUNNING' AND name = CASE scope WHEN 'QUEUE' THEN queue ELSE type END
                        ) AS running
                        FROM concurrency_limits ORDER BY scope, name
                        """)
                .query((rs, rowNum) -> new ConcurrencyLimit(
                        LimitScope.valueOf(rs.getString("scope")),
                        rs.getString("name"),
                        rs.getInt("max_running"),
                        rs.getInt("running")))
                .list();
    }

    /*
      Makes other claims wait until this transaction ends, if there are any limits. Without this, two
      nodes could count the running jobs at the same time and together start too many.
     */
    public void lockAll() {
        jdbc.sql("SELECT name FROM concurrency_limits ORDER BY scope, name FOR UPDATE").query(String.class).list();
    }

}
