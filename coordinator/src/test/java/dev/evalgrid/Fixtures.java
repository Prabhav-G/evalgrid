package dev.evalgrid;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Database setup and lookups shared by the tests. */
record Fixtures(JdbcClient jdbc) {

	void clear() {
		jdbc.sql("truncate jobs, tasks, results").update();
	}

	/**
	 * Adds a job and its tasks in one statement, like a real submission. Otherwise background
	 * upkeep could see the job before its tasks and complete it.
	 */
	UUID insertJob(int tasks) {
		return jdbc.sql("""
				with job as (
				    insert into jobs (idempotency_key, spec) values (:key, '{"model": "fake"}') returning id
				), added as (
				    insert into tasks (job_id, item_index, payload)
				    select job.id, i, jsonb_build_object('question', i)
				    from job, generate_series(0, :count - 1) i
				)
				select id from job
				""").param("key", UUID.randomUUID().toString()).param("count", tasks).query(UUID.class).single();
	}

	/** Moves waiting retries to the front of the queue, so tests don't sit through the backoff. */
	void skipBackoff() {
		jdbc.sql("""
				update tasks set run_after = now() - interval '1 hour' where id in (
				    select id from tasks where state = 'PENDING' and run_after > now()
				    for update skip locked
				)
				""").update();
	}

	void expireLease(long task) {
		jdbc.sql("update tasks set lease_expires_at = now() - interval '1 second' where id = ? and state = 'RUNNING'")
			.param(task)
			.update();
	}

	String taskState(long task) {
		return jdbc.sql("select state from tasks where id = ?").param(task).query(String.class).single();
	}

	String jobState(UUID job) {
		return jdbc.sql("select state from jobs where id = ?").param(job).query(String.class).single();
	}

	long count(String fromWhere) {
		return jdbc.sql("select count(*) from " + fromWhere).query(Long.class).single();
	}

}
