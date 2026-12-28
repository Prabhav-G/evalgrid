package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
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

// One connection per thread. The default pool of 10 would hide most of the contention.
@Import(TestcontainersConfiguration.class)
@SpringBootTest(properties = "spring.datasource.hikari.maximum-pool-size=32")
class LeaseConcurrencyTest {

	private static final int THREADS = 32;

	private static final int TASKS = 10_000;

	@Autowired
	TaskStore store;

	@Autowired
	JdbcClient jdbc;

	@BeforeEach
	void clearTables() {
		jdbc.sql("truncate jobs, tasks, results").update();
	}

	/**
	 * Nothing reaps expired leases here, so each task must be leased once, at attempt 1.
	 * A double lease raises the attempt to 2, so checking only for a repeated
	 * (task, attempt) pair would miss it.
	 */
	@Test
	@Timeout(60)
	void concurrentWorkersNeverLeaseTheSameTaskTwice() throws Exception {
		insertTasks(TASKS, "now()");

		List<LeasedTask> leased = new ArrayList<>();
		try (var pool = Executors.newFixedThreadPool(THREADS)) {
			var start = new CountDownLatch(1);
			List<Future<List<LeasedTask>>> workers = new ArrayList<>();
			for (int i = 0; i < THREADS; i++) {
				String worker = "worker-" + i;
				workers.add(pool.submit(() -> {
					start.await();
					return leaseUntilNoneRemain(worker);
				}));
			}
			start.countDown();
			for (var worker : workers) {
				leased.addAll(worker.get(50, TimeUnit.SECONDS));
			}
		}

		assertThat(leased).hasSize(TASKS);
		assertThat(leased.stream().map(LeasedTask::id).distinct().count()).isEqualTo(TASKS);
		assertThat(leased).allMatch(task -> task.attempt() == 1);
	}

	@Test
	void leaseRespectsLimitAndRecordsTheWorker() {
		insertTasks(5, "now()");

		List<LeasedTask> leased = store.lease("w1", 3);

		assertThat(leased).hasSize(3);
		assertThat(leased).allSatisfy(task -> {
			assertThat(task.spec()).contains("fake");
			assertThat(task.payload()).contains("question");
		});
		assertThat(jdbc.sql("""
				select count(*) from tasks
				where state = 'RUNNING' and worker_id = 'w1' and lease_expires_at > now()
				""").query(Long.class).single()).isEqualTo(3);
	}

	@Test
	void tasksWaitingForBackoffAreNotLeased() {
		insertTasks(1, "now() + interval '1 hour'");

		assertThat(store.lease("w1", 1)).isEmpty();
	}

	private List<LeasedTask> leaseUntilNoneRemain(String worker) {
		List<LeasedTask> mine = new ArrayList<>();
		while (true) {
			List<LeasedTask> batch = store.lease(worker, 10);
			mine.addAll(batch);
			// An empty batch can also mean the remaining rows are locked by other workers.
			if (batch.isEmpty() && pendingCount() == 0) {
				return mine;
			}
		}
	}

	private long pendingCount() {
		return jdbc.sql("select count(*) from tasks where state = 'PENDING'").query(Long.class).single();
	}

	private void insertTasks(int count, String runAfter) {
		UUID job = jdbc.sql("insert into jobs (idempotency_key, spec) values ('job', '{\"model\": \"fake\"}') returning id")
			.query(UUID.class).single();
		jdbc.sql("""
				insert into tasks (job_id, item_index, payload, run_after)
				select :job, i, jsonb_build_object('question', i), %s
				from generate_series(0, :count - 1) i
				""".formatted(runAfter)).param("job", job).param("count", count).update();
	}

}
