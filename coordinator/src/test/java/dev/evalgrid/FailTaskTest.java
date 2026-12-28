package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class FailTaskTest {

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
	void aRetryableFailureWaitsThenRunsAgain() {
		fixtures.insertJob(1);
		LeasedTask task = store.lease("w1", 1).getFirst();

		assertThat(store.fail(task.id(), task.attempt(), "timeout", true)).isEqualTo(FailOutcome.RETRYING);

		assertThat(store.lease("w1", 1)).as("still backing off").isEmpty();
		assertThat(fixtures.count("tasks where last_error = 'timeout' and run_after > now()")).isEqualTo(1);
		fixtures.skipBackoff();
		assertThat(store.lease("w1", 1).getFirst().attempt()).isEqualTo(2);
	}

	@Test
	void aTaskThatAlwaysFailsDiesAfterFourAttempts() {
		fixtures.insertJob(1);

		for (int attempt = 1; attempt <= 4; attempt++) {
			LeasedTask task = store.lease("w1", 1).getFirst();
			assertThat(task.attempt()).isEqualTo(attempt);
			assertThat(store.fail(task.id(), task.attempt(), "bad input", true))
				.isEqualTo(attempt < 4 ? FailOutcome.RETRYING : FailOutcome.DEAD);
			fixtures.skipBackoff();
		}

		assertThat(store.lease("w1", 1)).isEmpty();
	}

	@Test
	void aReadyRetryGoesBeforeNewTasks() {
		fixtures.insertJob(3);
		LeasedTask failing = store.lease("w1", 1).getFirst();
		store.fail(failing.id(), failing.attempt(), "timeout", true);
		jdbc.sql("update tasks set run_after = now() where id = ?").param(failing.id()).update();

		assertThat(store.lease("w1", 1)).extracting(LeasedTask::id).containsExactly(failing.id());
		assertThat(store.lease("w1", 5)).as("new tasks fill the rest").hasSize(2);
	}

	@Test
	void retriesAndNewTasksTogetherStayWithinTheLimit() {
		fixtures.insertJob(6);
		store.lease("w1", 2).forEach(task -> store.fail(task.id(), task.attempt(), "timeout", true));
		jdbc.sql("update tasks set run_after = now()").update();

		assertThat(store.lease("w1", 3)).extracting(LeasedTask::attempt).containsExactlyInAnyOrder(2, 2, 1);
	}

	@Test
	void aPermanentFailureIsNotRetried() {
		fixtures.insertJob(1);
		LeasedTask task = store.lease("w1", 1).getFirst();

		assertThat(store.fail(task.id(), task.attempt(), "unknown model", false)).isEqualTo(FailOutcome.DEAD);
	}

	@Test
	void anOlderAttemptCannotFailATaskLeasedAgain() {
		fixtures.insertJob(1);
		LeasedTask old = store.lease("w1", 1).getFirst();
		store.fail(old.id(), old.attempt(), "timeout", true);
		fixtures.skipBackoff();
		store.lease("w2", 1);

		assertThat(store.fail(old.id(), old.attempt(), "late", true)).isEqualTo(FailOutcome.STALE);
		assertThat(fixtures.taskState(old.id())).isEqualTo("RUNNING");
	}

}
