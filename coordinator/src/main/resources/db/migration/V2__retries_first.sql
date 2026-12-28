-- Retries are leased before new tasks, so this finds the ones that are ready.
create index tasks_retries on tasks (run_after, id) where state = 'PENDING' and attempt > 0;
