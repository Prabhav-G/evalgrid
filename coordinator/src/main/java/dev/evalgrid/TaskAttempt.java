package dev.evalgrid;

/** One attempt at a task, which identifies who holds its lease. */
public record TaskAttempt(long taskId, int attempt) {
}
