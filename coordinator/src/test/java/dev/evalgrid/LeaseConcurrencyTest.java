package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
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

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class LeaseConcurrencyTest {

	private static final int THREADS = 32;

	private static final int TASKS = 10_000;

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

	/**
	 * Nothing reaps expired leases here, so each task must be leased once, at attempt 1.
	 * A double lease raises the attempt to 2, so checking only for a repeated
	 * (task, attempt) pair would miss it.
	 */
	@Test
	@Timeout(60)
	void concurrentWorkersNeverLeaseTheSameTaskTwice() throws Exception {
		fixtures.insertJob(TASKS);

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
		fixtures.insertJob(5);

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
		fixtures.insertJob(1);
		jdbc.sql("update tasks set run_after = now() + interval '1 hour'").update();

		assertThat(store.lease("w1", 1)).isEmpty();
	}

	private List<LeasedTask> leaseUntilNoneRemain(String worker) {
		List<LeasedTask> mine = new ArrayList<>();
		while (true) {
			List<LeasedTask> batch = store.lease(worker, 10);
			mine.addAll(batch);
			// An empty batch can also mean the remaining rows are locked by other workers.
			if (batch.isEmpty() && fixtures.count("tasks where state = 'PENDING'") == 0) {
				return mine;
			}
		}
	}

}
