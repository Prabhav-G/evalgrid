package dev.evalgrid;

import java.util.UUID;

/**
 * A task handed to a worker. {@code attempt} is the fencing token: the worker must send it
 * back, and a report carrying an older attempt is rejected. {@code payload} and {@code spec}
 * are JSON.
 */
public record LeasedTask(long id, UUID jobId, int attempt, String payload, String spec) {
}
