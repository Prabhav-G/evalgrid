package dev.evalgrid;

public enum CompleteOutcome {

	/** The result was recorded. */
	ACCEPTED,

	/** This attempt's result was already recorded, so an earlier reply was probably lost. */
	DUPLICATE,

	/** The worker no longer owns the task. Its result was discarded. */
	STALE

}
