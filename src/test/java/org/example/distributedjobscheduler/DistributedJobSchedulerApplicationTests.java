package org.example.distributedjobscheduler;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
class DistributedJobSchedulerApplicationTests {

    @Autowired
    JdbcClient jdbc;

    @Test
    void startsAndMigratesDatabase() {
        Integer jobs = jdbc.sql("SELECT count(*) FROM jobs").query(Integer.class).single();

        assertThat(jobs).isZero();
    }

}
