package dev.evalgrid;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class TaskStore {

	// FOR UPDATE locks each picked row, so no other transaction can pick it too.
	// SKIP LOCKED makes concurrent callers move on to other rows instead of waiting.
	// Picking in a CTE runs the LIMIT exactly once; inside IN (...) some plans repeat it.
	// Retries go first. They become ready later than everything already queued, so otherwise one
	// failed task would hold up its job until all of that had run.
	private static final String LEASE = """
			with retries as materialized (
			    select id from tasks
			    where state = 'PENDING' and attempt > 0 and run_after <= now()
			    order by run_after, id
			    limit :n
			    for update skip locked
			), fresh as materialized (
			    select id from tasks
			    where state = 'PENDING' and attempt = 0 and run_after <= now()
			    order by run_after, id
			    limit :n - (select count(*) from retries)
			    for update skip locked
			), picked as (
			    select id from retries union all select id from fresh
			)
			update tasks t
			set state = 'RUNNING',
			    attempt = t.attempt + 1,
			    worker_id = :worker,
			    lease_expires_at = now() + interval '1 millisecond' * :leaseMs
			from picked, jobs j
			where t.id = picked.id and j.id = t.job_id
			returning t.id, t.job_id, t.attempt, t.payload, j.spec
			""";

	// Doubles per attempt up to 64 s. The random factor stops tasks that failed together
	// from all retrying at the same moment.
	private static final String BACKOFF = "interval '1 second' * power(2, least(attempt, 6)) * (0.5 + random() / 2)";

	private final JdbcClient jdbc;

	private final Duration leaseDuration;

	public TaskStore(JdbcClient jdbc, @Value("${evalgrid.lease-duration}") Duration leaseDuration) {
		this.jdbc = jdbc;
		this.leaseDuration = leaseDuration;
	}

	public Duration leaseDuration() {
		return leaseDuration;
	}

	/** Leases up to {@code n} ready tasks. The order of the returned list is unspecified. */
	public List<LeasedTask> lease(String workerId, int n) {
		return jdbc.sql(LEASE)
			.param("worker", workerId)
			.param("n", n)
			.param("leaseMs", leaseDuration.toMillis())
			.query((rs, row) -> new LeasedTask(rs.getLong("id"), rs.getObject("job_id", UUID.class),
					rs.getInt("attempt"), rs.getString("payload"), rs.getString("spec")))
			.list();
	}

	/**
	 * Records a result and finishes the task, but only for the attempt that currently holds the
	 * lease. Safe to call again if the reply is lost.
	 *
	 * <p>One statement does both, so they commit together with a single round trip to the
	 * database. Separate statements would hold a connection for three.
	 */
	public CompleteOutcome complete(long taskId, int attempt, TaskResult result) {
		int recorded = jdbc.sql("""
				with finished as (
				    update tasks set state = 'SUCCEEDED', lease_expires_at = null
				    where id = :id and attempt = :attempt and state = 'RUNNING'
				    returning id, attempt
				)
				insert into results (task_id, attempt, output, score, latency_ms)
				select id, attempt, :output, cast(:score as double precision), cast(:latency as int) from finished
				""")
			.param("id", taskId)
			.param("attempt", attempt)
			.param("output", result.output())
			.param("score", result.score())
			.param("latency", result.latencyMs())
			.update();
		if (recorded == 1) {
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

	/** Reports a failed attempt. The task is retried if the error allows it and attempts are left. */
	public FailOutcome fail(long taskId, int attempt, String error, boolean retryable) {
		return jdbc.sql("""
				update tasks
				set state = case when :retryable and attempt < max_attempts then 'PENDING' else 'DEAD' end,
				    run_after = now() + %s,
				    lease_expires_at = null,
				    last_error = :error
				where id = :id and attempt = :attempt and state = 'RUNNING'
				returning state
				""".formatted(BACKOFF))
			.param("retryable", retryable)
			.param("error", error)
			.param("id", taskId)
			.param("attempt", attempt)
			.query(String.class)
			.optional()
			.map(state -> state.equals("PENDING") ? FailOutcome.RETRYING : FailOutcome.DEAD)
			.orElse(FailOutcome.STALE);
	}

	/**
	 * Extends the leases a worker still holds. Returns the attempts it no longer owns, because
	 * they expired or were cancelled, so the worker can stop working on them.
	 */
	public List<TaskAttempt> heartbeat(List<TaskAttempt> held) {
		// Rows are locked in id order so this can't deadlock with a job being cancelled.
		Set<TaskAttempt> extended = jdbc.sql("""
				with mine as materialized (
				    select t.id from tasks t
				    join unnest(cast(:ids as bigint[]), cast(:attempts as int[])) as h (id, attempt)
				      on t.id = h.id and t.attempt = h.attempt
				    where t.state = 'RUNNING'
				    order by t.id
				    for update of t
				)
				update tasks t set lease_expires_at = now() + interval '1 millisecond' * :leaseMs
				from mine where t.id = mine.id
				returning t.id, t.attempt
				""")
			.param("leaseMs", leaseDuration.toMillis())
			.param("ids", held.stream().map(TaskAttempt::taskId).toArray(Long[]::new))
			.param("attempts", held.stream().map(TaskAttempt::attempt).toArray(Integer[]::new))
			.query((rs, row) -> new TaskAttempt(rs.getLong("id"), rs.getInt("attempt")))
			.set();
		return held.stream().filter(attempt -> !extended.contains(attempt)).toList();
	}

	/**
	 * Takes back up to {@code limit} tasks whose lease ran out and returns how many it took.
	 * Safe to run on every coordinator at once.
	 */
	public int reapExpired(int limit) {
		return jdbc.sql("""
				with expired as materialized (
				    select id from tasks
				    where state = 'RUNNING' and lease_expires_at < now()
				    order by lease_expires_at
				    limit :limit
				    for update skip locked
				)
				update tasks t
				set state = case when attempt < max_attempts then 'PENDING' else 'DEAD' end,
				    run_after = now() + %s,
				    lease_expires_at = null,
				    last_error = 'lease expired'
				from expired where t.id = expired.id
				""".formatted(BACKOFF)).param("limit", limit).update();
	}

	public QueueDepth depth() {
		return jdbc.sql("""
				select count(*) filter (where state = 'PENDING' and run_after <= now()) as ready,
				       count(*) filter (where state = 'PENDING' and run_after > now()) as waiting,
				       count(*) filter (where state = 'RUNNING') as running
				from tasks where state in ('PENDING', 'RUNNING')
				""")
			.query((rs, row) -> new QueueDepth(rs.getLong("ready"), rs.getLong("waiting"), rs.getLong("running")))
			.single();
	}

}
