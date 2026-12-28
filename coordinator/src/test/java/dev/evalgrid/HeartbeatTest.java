package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class HeartbeatTest {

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
	void extendsLeasesStillHeld() {
		fixtures.insertJob(2);
		List<TaskAttempt> held = leaseAll();
		jdbc.sql("update tasks set lease_expires_at = now() + interval '1 second'").update();

		assertThat(store.heartbeat(held)).isEmpty();

		assertThat(fixtures.count("tasks where lease_expires_at > now() + interval '20 seconds'")).isEqualTo(2);
	}

	@Test
	void reportsAttemptsTheWorkerNoLongerOwns() {
		fixtures.insertJob(3);
		List<TaskAttempt> held = leaseAll();
		TaskAttempt cancelled = held.get(0);
		TaskAttempt leasedAgain = held.get(1);
		jdbc.sql("update tasks set state = 'CANCELLED' where id = ?").param(cancelled.taskId()).update();
		jdbc.sql("update tasks set attempt = 2 where id = ?").param(leasedAgain.taskId()).update();

		assertThat(store.heartbeat(held)).containsExactlyInAnyOrder(cancelled, leasedAgain);
	}

	@Test
	void aWorkerWithNoTasksCanStillHeartbeat() {
		assertThat(store.heartbeat(List.of())).isEmpty();
	}

	private List<TaskAttempt> leaseAll() {
		return store.lease("w1", 10).stream().map(task -> new TaskAttempt(task.id(), task.attempt())).toList();
	}

}
