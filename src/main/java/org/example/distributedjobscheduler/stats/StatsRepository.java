package org.example.distributedjobscheduler.stats;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class StatsRepository {

    private final JdbcClient jdbc;

    StatsRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /*
      Pending and running jobs are read separately, so that each part can use its partial index and does
      not read all the finished jobs. Only the 100 busiest queues are included, because clients can create
      any number of them.
     */
    Stats load() {
        var queues = jdbc.sql("""
                        SELECT queue, sum(due) AS due, sum(scheduled) AS scheduled, sum(running) AS running,
                               COALESCE(max(oldest_due), 0) AS oldest_due
                        FROM (
                            SELECT queue,
                                   count(*) FILTER (WHERE next_attempt_at <= now()) AS due,
                                   count(*) FILTER (WHERE next_attempt_at > now()) AS scheduled,
                                   0 AS running,
                                   extract(epoch FROM max(now() - next_attempt_at)
                                       FILTER (WHERE next_attempt_at <= now())) AS oldest_due
                            FROM jobs WHERE status = 'PENDING' GROUP BY queue
                            UNION ALL
                            SELECT queue, 0, 0, count(*), NULL
                            FROM jobs WHERE status = 'RUNNING' GROUP BY queue
                        ) AS parts
                        GROUP BY queue
                        ORDER BY sum(due) + sum(running) DESC, queue
                        LIMIT 100
                        """)
                .query((rs, rowNum) -> new QueueStats(
                        rs.getString("queue"),
                        rs.getLong("due"),
                        rs.getLong("scheduled"),
                        rs.getLong("running"),
                        rs.getDouble("oldest_due")))
                .list();
        long deadJobs = jdbc.sql("SELECT count(*) FROM jobs WHERE status = 'DEAD'").query(Long.class).single();
        return new Stats(queues, deadJobs);
    }

}
