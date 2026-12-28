-- Leases up to max_tasks ready tasks, in no particular order.
--
-- FOR UPDATE locks each picked row, so no other transaction can pick it too. SKIP LOCKED makes
-- concurrent callers move on to other rows instead of waiting. Picking in a CTE runs each LIMIT once.
--
-- Retries go first. They become ready later than everything already queued, so otherwise one failed
-- task would hold up its job until all of that had run.
create function lease_tasks(worker text, max_tasks int, lease_ms bigint)
returns table (task_id bigint, job uuid, task_attempt int, item jsonb, job_spec jsonb)
language plpgsql
-- Postgres picks a plan from statistics, which always lag behind a queue. After a finished job they say
-- that almost nothing is waiting, and it would read and sort the whole queue for every lease. These
-- settings apply only inside this function, and make it walk the indexes in order.
set enable_sort = off
set enable_seqscan = off
set enable_bitmapscan = off
set enable_hashjoin = off
set enable_mergejoin = off
set jit = off  -- the settings above make plans look expensive enough to compile, which takes 70 ms
as $$
begin
    return query
    with retries as materialized (
        select t.id from tasks t
        where t.state = 'PENDING' and t.attempt > 0 and t.run_after <= now()
        order by t.run_after, t.id
        limit max_tasks
        for update skip locked
    ), fresh as materialized (
        select t.id from tasks t
        where t.state = 'PENDING' and t.attempt = 0 and t.run_after <= now()
        order by t.run_after, t.id
        limit max_tasks
        for update skip locked
    ), picked as materialized (
        select q.id from (select 1 as turn, r.id from retries r union all select 2, f.id from fresh f) q
        order by q.turn
        limit max_tasks
    )
    update tasks t
    set state = 'RUNNING',
        attempt = t.attempt + 1,
        worker_id = worker,
        lease_expires_at = now() + interval '1 millisecond' * lease_ms
    from picked, jobs j
    where t.id = picked.id and j.id = t.job_id
    returning t.id, t.job_id, t.attempt, t.payload, j.spec;
end
$$;
