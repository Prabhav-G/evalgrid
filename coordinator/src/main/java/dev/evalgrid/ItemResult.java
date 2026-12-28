package dev.evalgrid;

import com.fasterxml.jackson.annotation.JsonRawValue;

/**
 * One dataset item and what became of it. {@code item} is JSON. {@code output}, {@code score} and
 * {@code latencyMs} are null until the task succeeds. {@code lastError} is the latest failure,
 * which a later attempt may have recovered from.
 */
public record ItemResult(int index, String state, int attempts, @JsonRawValue String item, String output, Double score,
		Integer latencyMs, String lastError) {
}
