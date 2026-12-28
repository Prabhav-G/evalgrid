package dev.evalgrid;

public enum FailOutcome {

	/** The task will run again after a backoff. */
	RETRYING,

	/** The error was permanent or no attempts were left. */
	DEAD,

	/** The worker no longer owns the task. Its report was ignored. */
	STALE

}
