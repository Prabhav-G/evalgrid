package dev.evalgrid;

/** What a worker reports for a finished task. {@code score} is null if it could not be scored. */
public record TaskResult(String output, Double score, int latencyMs) {
}
