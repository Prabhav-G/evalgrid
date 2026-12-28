package dev.evalgrid;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;

/** Database setup and lookups shared by the tests. */
record Fixtures(JdbcClient jdbc) {

	void clear() {
		jdbc.sql("truncate jobs, tasks, results").update();
	}

	UUID insertJob(int tasks) {
		UUID job = jdbc.sql("insert into jobs (idempotency_key, spec) values (?, '{\"model\": \"fake\"}') returning id")
			.param(UUID.randomUUID().toString())
			.query(UUID.class)
			.single();
		jdbc.sql("""
				insert into tasks (job_id, item_index, payload)
				select :job, i, jsonb_build_object('question', i)
				from generate_series(0, :count - 1) i
				""").param("job", job).param("count", tasks).update();
		return job;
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
