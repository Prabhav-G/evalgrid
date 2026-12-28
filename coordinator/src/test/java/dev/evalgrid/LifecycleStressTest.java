package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Unreliable workers, two coordinators' upkeep and a cancellation all run at once. Afterwards
 * every task must have ended, with exactly one result for each task that succeeded.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class LifecycleStressTest {

	private static final int WORKERS = 16;

	private static final int TASKS_PER_JOB = 1_000;

	@Autowired
	TaskStore store;

	@Autowired
	JobStore jobs;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	final Set<TaskAttempt> accepted = ConcurrentHashMap.newKeySet();

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
	}

	@Test
	@Timeout(60)
	void everyTaskEndsWithExactlyOneOutcome() throws Exception {
		// The seed repeats the workers' choices, though not the exact thread timing.
		long seed = Long.getLong("stress.seed", System.nanoTime());
		System.out.println("LifecycleStressTest seed: " + seed);
		UUID finished = fixtures.insertJob(TASKS_PER_JOB);
		UUID cancelled = fixtures.insertJob(TASKS_PER_JOB);

		List<Callable<Void>> actors = new ArrayList<>();
		for (int i = 0; i < WORKERS; i++) {
			String name = "worker-" + i;
			Random random = new Random(seed + i);
			actors.add(() -> work(name, random));
		}
		actors.add(this::maintain);
		actors.add(this::maintain);
		actors.add(() -> {
			while (fixtures.count("results") < TASKS_PER_JOB + 200) {
				Thread.sleep(1);
			}
			jobs.cancel(cancelled);
			return null;
		});
		try (var pool = Executors.newFixedThreadPool(actors.size())) {
			List<Future<Void>> running = actors.stream().map(pool::submit).toList();
			try {
				for (var actor : running) {
					actor.get(50, TimeUnit.SECONDS);
				}
			}
			finally {
				pool.shutdownNow();
			}
		}

		assertThat(fixtures.jobState(finished)).isEqualTo("COMPLETED");
		assertThat(fixtures.jobState(cancelled)).isEqualTo("CANCELLED");
		assertThat(fixtures.count("tasks where state in ('SUCCEEDED', 'DEAD', 'CANCELLED')"))
			.isEqualTo(2 * TASKS_PER_JOB);
		assertThat(fixtures.count("tasks where state = 'CANCELLED'")).as("the cancel landed mid-run").isPositive();
		assertThat(fixtures.count("tasks where attempt > max_attempts")).isZero();
		assertThat(fixtures.count("tasks where state = 'SUCCEEDED'")).isEqualTo(accepted.size());
		Set<TaskAttempt> recorded = jdbc
			.sql("""
					select r.task_id, r.attempt from results r
					join tasks t on t.id = r.task_id and t.attempt = r.attempt and t.state = 'SUCCEEDED'
					""")
			.query((rs, row) -> new TaskAttempt(rs.getLong(1), rs.getInt(2)))
			.set();
		assertThat(recorded).isEqualTo(accepted);
		assertThat(fixtures.count("results")).isEqualTo(accepted.size());
	}

	private Void work(String name, Random random) throws InterruptedException {
		while (unfinishedJobs()) {
			List<LeasedTask> batch = store.lease(name, 5);
			store.heartbeat(batch.stream().map(task -> new TaskAttempt(task.id(), task.attempt())).toList());
			for (LeasedTask task : batch) {
				int roll = random.nextInt(100);
				if (roll < 60) {
					complete(task);
				}
				else if (roll < 70) { // the reply was lost, so report again
					if (complete(task) == CompleteOutcome.ACCEPTED) {
						assertThat(complete(task)).isEqualTo(CompleteOutcome.DUPLICATE);
					}
				}
				else if (roll < 80) {
					store.fail(task.id(), task.attempt(), "timeout", true);
				}
				else if (roll < 83) {
					store.fail(task.id(), task.attempt(), "bad input", false);
				}
				else { // the worker crashed, or froze past its lease and then reported late
					fixtures.expireLease(task.id());
					if (roll >= 92) {
						waitForNewerAttempt(task);
						complete(task);
					}
				}
			}
			if (batch.isEmpty()) {
				Thread.sleep(1);
			}
		}
		return null;
	}

	/** Makes the late report overlap with the attempt that replaced it, when there is one. */
	private void waitForNewerAttempt(LeasedTask task) {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50);
		while (System.nanoTime() < deadline && fixtures
			.count("tasks where state = 'RUNNING' and id = " + task.id() + " and attempt > " + task.attempt()) == 0) {
			Thread.onSpinWait();
		}
	}

	private CompleteOutcome complete(LeasedTask task) {
		CompleteOutcome outcome = store.complete(task.id(), task.attempt(), new TaskResult("42", 1.0, 5));
		if (outcome == CompleteOutcome.ACCEPTED) {
			assertThat(accepted.add(new TaskAttempt(task.id(), task.attempt()))).as("accepted once").isTrue();
		}
		return outcome;
	}

	private Void maintain() throws InterruptedException {
		while (unfinishedJobs()) {
			store.reapExpired(50);
			fixtures.skipBackoff();
			jobs.completeFinished();
			Thread.sleep(1);
		}
		return null;
	}

	private boolean unfinishedJobs() {
		return fixtures.count("jobs where state = 'RUNNING'") > 0;
	}

}
