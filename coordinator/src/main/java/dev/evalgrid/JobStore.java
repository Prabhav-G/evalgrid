package dev.evalgrid;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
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
	 * Creates a job with one task per item, or finds the job already created with this key.
	 *
	 * @param spec a JSON object
	 * @param items a JSON array
	 */
	@Transactional
	public Submission submit(String idempotencyKey, String spec, String items) {
		// If the same key is being inserted right now, this waits for that transaction to end.
		Optional<UUID> created = jdbc.sql("""
				insert into jobs (idempotency_key, spec) values (:key, cast(:spec as jsonb))
				on conflict (idempotency_key) do nothing
				returning id
				""").param("key", idempotencyKey).param("spec", spec).query(UUID.class).optional();
		if (created.isPresent()) {
			jdbc.sql("""
					insert into tasks (job_id, item_index, payload)
					select :job, position - 1, item
					from jsonb_array_elements(cast(:items as jsonb)) with ordinality as i (item, position)
					""").param("job", created.get()).param("items", items).update();
			return new Submission(created.get(), Submission.Outcome.CREATED);
		}
		// Comparing as jsonb ignores differences in spacing and key order.
		return jdbc.sql("""
				select id, spec = cast(:spec as jsonb) and cast(:items as jsonb) = (
				    select jsonb_agg(payload order by item_index) from tasks where job_id = jobs.id
				) as same
				from jobs where idempotency_key = :key
				""")
			.param("key", idempotencyKey)
			.param("spec", spec)
			.param("items", items)
			.query((rs, row) -> new Submission(rs.getObject("id", UUID.class),
					rs.getBoolean("same") ? Submission.Outcome.REPEATED : Submission.Outcome.KEY_REUSED))
			.single();
	}

	public Optional<JobProgress> progress(UUID jobId) {
		return jdbc.sql("""
				select j.*, count(t.id) as total,
				       count(*) filter (where t.state = 'PENDING') as pending,
				       count(*) filter (where t.state = 'RUNNING') as running,
				       count(*) filter (where t.state = 'SUCCEEDED') as succeeded,
				       count(*) filter (where t.state = 'DEAD') as dead,
				       count(*) filter (where t.state = 'CANCELLED') as cancelled,
				       avg(r.score) as mean_score
				from jobs j
				left join tasks t on t.job_id = j.id
				left join results r on r.task_id = t.id
				where j.id = :id
				group by j.id
				""")
			.param("id", jobId)
			.query((rs, row) -> new JobProgress(readJob(rs),
					new JobProgress.TaskCounts(rs.getLong("total"), rs.getLong("pending"), rs.getLong("running"),
							rs.getLong("succeeded"), rs.getLong("dead"), rs.getLong("cancelled")),
					rs.getObject("mean_score", Double.class)))
			.optional();
	}

	/** Returns the most recently submitted jobs, newest first. */
	public List<Job> latest(int limit) {
		return jdbc.sql("select * from jobs order by created_at desc, id limit :limit")
			.param("limit", limit)
			.query((rs, row) -> readJob(rs))
			.list();
	}

	/**
	 * Returns up to {@code limit} items after the given index, in dataset order. Unfinished items
	 * are included, so paging through a running job never skips any.
	 */
	public List<ItemResult> results(UUID jobId, int after, int limit) {
		return jdbc.sql("""
				select t.item_index, t.state, t.attempt, t.payload, t.last_error, r.output, r.score, r.latency_ms
				from tasks t left join results r on r.task_id = t.id
				where t.job_id = :job and t.item_index > :after
				order by t.item_index
				limit :limit
				""")
			.param("job", jobId)
			.param("after", after)
			.param("limit", limit)
			.query((rs, row) -> new ItemResult(rs.getInt("item_index"), rs.getString("state"), rs.getInt("attempt"),
					rs.getString("payload"), rs.getString("output"), rs.getObject("score", Double.class),
					rs.getObject("latency_ms", Integer.class), rs.getString("last_error")))
			.list();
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

	private static Job readJob(ResultSet rs) throws SQLException {
		OffsetDateTime finishedAt = rs.getObject("finished_at", OffsetDateTime.class);
		return new Job(rs.getObject("id", UUID.class), rs.getString("state"),
				rs.getObject("created_at", OffsetDateTime.class).toInstant(),
				finishedAt == null ? null : finishedAt.toInstant(), rs.getString("spec"));
	}

}
