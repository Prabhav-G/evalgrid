package dev.evalgrid;

/**
 * How far a job has got. {@code meanScore} covers only tasks that succeeded and were scored, and
 * is null if there are none, so read it alongside {@code tasks.dead}.
 */
public record JobProgress(Job job, TaskCounts tasks, Double meanScore) {

	public record TaskCounts(long total, long pending, long running, long succeeded, long dead, long cancelled) {
	}

}
