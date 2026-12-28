package dev.evalgrid;

import java.util.List;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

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

}
