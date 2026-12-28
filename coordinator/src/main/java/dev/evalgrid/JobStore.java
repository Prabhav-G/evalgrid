package dev.evalgrid;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JobStore {

	private final JdbcClient jdbc;

	public JobStore(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/**
	 * Cancels a running job and its unfinished tasks. Results already recorded are kept.
	 * Returns false if the job doesn't exist or has already ended.
	 */
	@Transactional
	public boolean cancel(UUID jobId) {
		int cancelled = jdbc
			.sql("update jobs set state = 'CANCELLED', finished_at = now() where id = :id and state = 'RUNNING'")
			.param("id", jobId)
			.update();
		if (cancelled == 0) {
			return false;
		}
		// Rows are locked in id order so this can't deadlock with a heartbeat.
		jdbc.sql("""
				with unfinished as materialized (
				    select id from tasks
				    where job_id = :id and state in ('PENDING', 'RUNNING')
				    order by id
				    for update
				)
				update tasks t set state = 'CANCELLED', lease_expires_at = null
				from unfinished where t.id = unfinished.id
				""").param("id", jobId).update();
		return true;
	}

	/**
	 * Completes every running job with no unfinished tasks and returns how many it completed.
	 * Checking when a task completes would miss jobs whose last two tasks finish together, as
	 * neither transaction sees the other's change.
	 */
	public int completeFinished() {
		return jdbc.sql("""
				update jobs j set state = 'COMPLETED', finished_at = now()
				where state = 'RUNNING' and not exists (
				    select 1 from tasks t
				    where t.job_id = j.id and t.state in ('PENDING', 'RUNNING')
				)
				""").update();
	}

}
