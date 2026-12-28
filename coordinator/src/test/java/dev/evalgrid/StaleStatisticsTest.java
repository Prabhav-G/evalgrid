package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * After a finished job, the database's statistics say that no task is waiting or running. Worker
 * calls on the next job must still read only the rows they need, not the whole queue.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class StaleStatisticsTest {

	private static final int TASKS = 5_000;

	@Autowired
	TaskStore store;

	@Autowired
	JdbcClient jdbc;

	@Autowired
	PlatformTransactionManager transactions;

	@BeforeEach
	void finishAJobAndSubmitAnother() {
		Fixtures fixtures = new Fixtures(jdbc);
		fixtures.clear();
		fixtures.insertJob(TASKS);
		jdbc.sql("update tasks set state = 'SUCCEEDED'").update();
		jdbc.sql("vacuum analyze tasks").update();
		fixtures.insertJob(TASKS);
	}

	@Test
	void leasing() {
		assertReadsFewRows(() -> store.lease("w1", 10));
	}

	@Test
	void completing() {
		LeasedTask task = lease();
		assertReadsFewRows(() -> store.complete(task.id(), task.attempt(), new TaskResult("42", 1.0, 5)));
	}

	@Test
	void failing() {
		LeasedTask task = lease();
		assertReadsFewRows(() -> store.fail(task.id(), task.attempt(), "timeout", true));
	}

	@Test
	void heartbeats() {
		LeasedTask task = lease();
		assertReadsFewRows(() -> store.heartbeat(List.of(new TaskAttempt(task.id(), task.attempt()))));
	}

	private LeasedTask lease() {
		return store.lease("w1", 1000).getLast();
	}

	/** The counts belong to one connection, so a transaction keeps both reads on the same one. */
	private void assertReadsFewRows(Runnable call) {
		long read = new TransactionTemplate(transactions).execute(status -> {
			long before = rowsReadSoFar();
			call.run();
			return rowsReadSoFar() - before;
		});
		assertThat(read).as("rows and index entries read").isLessThan(200);
	}

	private long rowsReadSoFar() {
		return jdbc.sql("""
				select pg_stat_get_xact_tuples_returned(oid) + (
				    select sum(pg_stat_get_xact_tuples_returned(indexrelid)) from pg_index where indrelid = pg_class.oid)
				from pg_class where relname = 'tasks'
				""").query(Long.class).single();
	}

}
