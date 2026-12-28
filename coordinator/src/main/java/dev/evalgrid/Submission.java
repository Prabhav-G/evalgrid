package dev.evalgrid;

import java.util.UUID;

/** The job that holds an idempotency key, and how it relates to the job just submitted. */
public record Submission(UUID jobId, Outcome outcome) {

	public enum Outcome {

		CREATED,

		/** The same job was already submitted with this key. */
		REPEATED,

		/** A different job was already submitted with this key. */
		KEY_REUSED

	}

}
