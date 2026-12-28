package dev.evalgrid;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonRawValue;

/** {@code spec} is JSON and is sent to clients as is. */
public record Job(UUID id, String state, Instant createdAt, Instant finishedAt, @JsonRawValue String spec) {
}
