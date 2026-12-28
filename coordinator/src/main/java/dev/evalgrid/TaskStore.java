package dev.evalgrid;

import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class TaskStore {

	// FOR UPDATE locks each picked row, so no other transaction can pick it too.
	// SKIP LOCKED makes concurrent callers move on to other rows instead of waiting.
	// Picking in a CTE runs the LIMIT exactly once; inside IN (...) some plans repeat it.
	private static final String LEASE = """
			with picked as materialized (
			    select id from tasks
			    where state = 'PENDING' and run_after <= now()
			    order by run_after, id
			    limit :n
			    for update skip locked
			)
			update tasks t
			set state = 'RUNNING',
			    attempt = t.attempt + 1,
			    worker_id = :worker,
			    lease_expires_at = now() + interval '30 seconds'
			from picked, jobs j
			where t.id = picked.id and j.id = t.job_id
			returning t.id, t.job_id, t.attempt, t.payload, j.spec
			""";

	private final JdbcClient jdbc;

	public TaskStore(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/** Leases up to {@code n} ready tasks. The order of the returned list is unspecified. */
	public List<LeasedTask> lease(String workerId, int n) {
		return jdbc.sql(LEASE)
			.param("worker", workerId)
			.param("n", n)
			.query((rs, row) -> new LeasedTask(rs.getLong("id"), rs.getObject("job_id", UUID.class),
					rs.getInt("attempt"), rs.getString("payload"), rs.getString("spec")))
			.list();
	}

	/**
	 * Records a result and finishes the task in one transaction, but only for the attempt that
	 * currently holds the lease. Safe to call again if the reply is lost.
	 */
	@Transactional
	public CompleteOutcome complete(long taskId, int attempt, TaskResult result) {
		int updated = jdbc.sql("""
				update tasks set state = 'SUCCEEDED', lease_expires_at = null
				where id = :id and attempt = :attempt and state = 'RUNNING'
				""").param("id", taskId).param("attempt", attempt).update();
		if (updated == 1) {
			jdbc.sql("""
					insert into results (task_id, attempt, output, score, latency_ms)
					values (:id, :attempt, :output, :score, :latency)
					""")
				.param("id", taskId)
				.param("attempt", attempt)
				.param("output", result.output())
				.param("score", result.score())
				.param("latency", result.latencyMs())
				.update();
			return CompleteOutcome.ACCEPTED;
		}
		boolean alreadyRecorded = jdbc
			.sql("select exists (select 1 from results where task_id = :id and attempt = :attempt)")
			.param("id", taskId)
			.param("attempt", attempt)
			.query(Boolean.class)
			.single();
		return alreadyRecorded ? CompleteOutcome.DUPLICATE : CompleteOutcome.STALE;
	}

}
