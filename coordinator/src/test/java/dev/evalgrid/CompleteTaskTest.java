package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class CompleteTaskTest {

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
	void recordsTheResultAndFinishesTheTask() {
		LeasedTask task = leaseOne();

		assertThat(complete(task, "42")).isEqualTo(CompleteOutcome.ACCEPTED);

		assertThat(fixtures.taskState(task.id())).isEqualTo("SUCCEEDED");
		assertThat(recordedOutput(task)).isEqualTo("42");
	}

	@Test
	void repeatingACompletionIsHarmless() {
		LeasedTask task = leaseOne();
		complete(task, "first");

		assertThat(complete(task, "second")).isEqualTo(CompleteOutcome.DUPLICATE);

		assertThat(recordedOutput(task)).isEqualTo("first");
	}

	@Test
	void anOlderAttemptCannotFinishATaskLeasedAgain() {
		LeasedTask old = leaseOne();
		jdbc.sql("update tasks set state = 'PENDING'").update();
		LeasedTask current = store.lease("w2", 1).getFirst();

		assertThat(complete(old, "late")).isEqualTo(CompleteOutcome.STALE);
		assertThat(fixtures.taskState(old.id())).isEqualTo("RUNNING");

		assertThat(complete(current, "current")).isEqualTo(CompleteOutcome.ACCEPTED);
		assertThat(complete(old, "late")).isEqualTo(CompleteOutcome.STALE);
		assertThat(recordedOutput(current)).isEqualTo("current");
	}

	@Test
	void anUnscoredResultIsAllowed() {
		LeasedTask task = leaseOne();

		assertThat(store.complete(task.id(), task.attempt(), new TaskResult("?", null, 5)))
			.isEqualTo(CompleteOutcome.ACCEPTED);
	}

	@Test
	void ifTheResultCannotBeSavedTheTaskStaysUnfinished() {
		LeasedTask task = leaseOne();
		jdbc.sql("insert into results (task_id, attempt) values (?, 0)").param(task.id()).update();

		assertThatThrownBy(() -> complete(task, "42")).isInstanceOf(DuplicateKeyException.class);

		assertThat(fixtures.taskState(task.id())).isEqualTo("RUNNING");
	}

	private LeasedTask leaseOne() {
		fixtures.insertJob(1);
		return store.lease("w1", 1).getFirst();
	}

	private CompleteOutcome complete(LeasedTask task, String output) {
		return store.complete(task.id(), task.attempt(), new TaskResult(output, 1.0, 5));
	}

	private String recordedOutput(LeasedTask task) {
		return jdbc.sql("select output from results where task_id = ?").param(task.id()).query(String.class).single();
	}

}
