package dev.evalgrid;

/**
 * Unfinished tasks across all jobs.
 *
 * @param ready can be leased now
 * @param waiting retries still in backoff
 * @param running held by a worker
 */
public record QueueDepth(long ready, long waiting, long running) {
}
