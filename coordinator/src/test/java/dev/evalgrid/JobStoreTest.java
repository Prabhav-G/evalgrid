package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class JobStoreTest {

	@Autowired
	TaskStore store;

	@Autowired
	JobStore jobs;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
	}

	@Test
	void cancellingStopsUnfinishedTasksAndKeepsResults() {
		UUID job = fixtures.insertJob(3);
		UUID other = fixtures.insertJob(1);
		List<LeasedTask> leased = store.lease("w1", 2);
		complete(leased.get(0));

		assertThat(jobs.cancel(job)).isTrue();

		assertThat(fixtures.jobState(job)).isEqualTo("CANCELLED");
		assertThat(fixtures.count("tasks where state = 'CANCELLED'")).isEqualTo(2);
		assertThat(fixtures.count("results")).isEqualTo(1);
		assertThat(complete(leased.get(1))).as("cancelled while running").isEqualTo(CompleteOutcome.STALE);
		assertThat(store.lease("w1", 10)).extracting(LeasedTask::jobId).containsExactly(other);
	}

	@Test
	void onlyARunningJobCanBeCancelled() {
		UUID job = fixtures.insertJob(1);
		jobs.cancel(job);

		assertThat(jobs.cancel(job)).isFalse();
		assertThat(jobs.cancel(UUID.randomUUID())).isFalse();
	}

	@Test
	void aJobCompletesOnceEveryTaskHasEnded() {
		UUID job = fixtures.insertJob(2);
		List<LeasedTask> leased = store.lease("w1", 2);
		complete(leased.get(0));
		assertThat(jobs.completeFinished()).isZero();

		store.fail(leased.get(1).id(), 1, "bad input", false);

		assertThat(jobs.completeFinished()).isEqualTo(1);
		assertThat(fixtures.jobState(job)).isEqualTo("COMPLETED");
		assertThat(jobs.cancel(job)).isFalse();
	}

	private CompleteOutcome complete(LeasedTask task) {
		return store.complete(task.id(), task.attempt(), new TaskResult("42", 1.0, 5));
	}

}
