package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "evalgrid.maintenance.enabled=true")
class MaintenanceTest {

	@Autowired
	TaskStore store;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
	}

	@Test
	void expiredLeasesAndFinishedJobsAreHandledInTheBackground() throws Exception {
		UUID job = fixtures.insertJob(1);
		jdbc.sql("update tasks set max_attempts = 1").update();
		fixtures.expireLease(store.lease("w1", 1).getFirst().id());

		Instant deadline = Instant.now().plus(Duration.ofSeconds(15));
		while (!fixtures.jobState(job).equals("COMPLETED") && Instant.now().isBefore(deadline)) {
			Thread.sleep(100);
		}

		assertThat(fixtures.jobState(job)).isEqualTo("COMPLETED");
		assertThat(fixtures.count("tasks where state = 'DEAD'")).isEqualTo(1);
	}

}
