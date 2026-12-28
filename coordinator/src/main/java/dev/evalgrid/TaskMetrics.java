package dev.evalgrid;

import java.time.Duration;
import java.util.Locale;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import org.springframework.stereotype.Component;

/**
 * What happens to tasks, for Prometheus. Spring already times every gRPC call and reports on the
 * connection pool.
 *
 * <p>Counts are per coordinator, so add them up. Queue depth comes from the shared database, so
 * every coordinator reports the same tasks: take the maximum instead.
 */
@Component
class TaskMetrics {

	private final MeterRegistry registry;

	private final Counter leased;

	private final Counter expired;

	private final Timer duration;

	private volatile QueueDepth depth;

	TaskMetrics(MeterRegistry registry) {
		this.registry = registry;
		this.leased = registry.counter("evalgrid.tasks.leased");
		this.expired = registry.counter("evalgrid.leases.expired");
		this.duration = Timer.builder("evalgrid.task.duration")
			.description("Time a worker spent on each accepted result")
			.publishPercentileHistogram()
			.minimumExpectedValue(Duration.ofMillis(10))
			.maximumExpectedValue(Duration.ofMinutes(5))
			.register(registry);
		// Start every count at zero, or Prometheus would miss the first increase.
		for (CompleteOutcome outcome : CompleteOutcome.values()) {
			completed(outcome);
		}
		for (FailOutcome outcome : FailOutcome.values()) {
			failed(outcome);
		}
		Gauge.builder("evalgrid.queue.tasks", () -> depth == null ? null : depth.ready())
			.tag("state", "ready")
			.register(registry);
		Gauge.builder("evalgrid.queue.tasks", () -> depth == null ? null : depth.waiting())
			.tag("state", "waiting")
			.register(registry);
		Gauge.builder("evalgrid.queue.tasks", () -> depth == null ? null : depth.running())
			.tag("state", "running")
			.register(registry);
	}

	void recordLeased(int tasks) {
		leased.increment(tasks);
	}

	void recordCompleted(CompleteOutcome outcome, int latencyMs) {
		completed(outcome).increment();
		if (outcome == CompleteOutcome.ACCEPTED) {
			duration.record(Duration.ofMillis(latencyMs));
		}
	}

	void recordFailed(FailOutcome outcome) {
		failed(outcome).increment();
	}

	void recordExpired(int tasks) {
		expired.increment(tasks);
	}

	/** Null means unknown, which shows as a gap rather than a stale number. */
	void setDepth(QueueDepth depth) {
		this.depth = depth;
	}

	private Counter completed(CompleteOutcome outcome) {
		return registry.counter("evalgrid.tasks.completed", "outcome", outcome.name().toLowerCase(Locale.ROOT));
	}

	private Counter failed(FailOutcome outcome) {
		return registry.counter("evalgrid.tasks.failed", "outcome", outcome.name().toLowerCase(Locale.ROOT));
	}

}
