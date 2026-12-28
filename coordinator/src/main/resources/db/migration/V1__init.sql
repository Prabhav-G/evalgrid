create table jobs (
    id              uuid primary key default gen_random_uuid(),
    idempotency_key text not null unique,
    spec            jsonb not null,
    state           text not null default 'RUNNING'
                    check (state in ('RUNNING', 'COMPLETED', 'CANCELLED')),
    created_at      timestamptz not null default now(),
    finished_at     timestamptz
);

create table tasks (
    id               bigint generated always as identity primary key,
    job_id           uuid not null references jobs (id),
    item_index       int not null,
    payload          jsonb not null,
    state            text not null default 'PENDING'
                     check (state in ('PENDING', 'RUNNING', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
    attempt          int not null default 0,
    max_attempts     int not null default 4,
    worker_id        text,
    lease_expires_at timestamptz,
    -- Never null: "run_after <= now()" would silently skip the task forever.
    run_after        timestamptz not null default now(),
    last_error       text,
    unique (job_id, item_index)
);

-- The primary key makes the database itself refuse a second result for a task.
create table results (
    task_id    bigint primary key references tasks (id),
    attempt    int not null,
    output     text,
    score      double precision,
    latency_ms int,
    created_at timestamptz not null default now()
);

-- Partial indexes stay small as finished tasks pile up.
create index tasks_leasable on tasks (run_after, id) where state = 'PENDING';
create index tasks_expiring on tasks (lease_expires_at) where state = 'RUNNING';
-- For the job finalizer: "does this job still have unfinished tasks?"
create index tasks_unfinished on tasks (job_id) where state in ('PENDING', 'RUNNING');
