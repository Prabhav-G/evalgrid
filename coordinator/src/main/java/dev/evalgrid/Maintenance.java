package dev.evalgrid;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/** Background upkeep. Every coordinator runs it, with no leader, because each step is safe to run twice. */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "evalgrid.maintenance.enabled", matchIfMissing = true)
class Maintenance {

	private static final int BATCH = 500;

	private final TaskStore tasks;

	private final JobStore jobs;

	private final TaskMetrics metrics;

	Maintenance(TaskStore tasks, JobStore jobs, TaskMetrics metrics) {
		this.tasks = tasks;
		this.jobs = jobs;
		this.metrics = metrics;
	}

	@Scheduled(fixedDelay = 1000)
	void reapExpiredLeases() {
		int expired;
		do {
			expired = tasks.reapExpired(BATCH);
			metrics.recordExpired(expired);
		}
		while (expired == BATCH); // a full batch means more may be waiting
	}

	@Scheduled(fixedDelay = 1000)
	void completeFinishedJobs() {
		jobs.completeFinished();
	}

	@Scheduled(fixedDelay = 5000)
	void measureQueue() {
		QueueDepth depth = null; // stays unknown if the database can't be reached
		try {
			depth = tasks.depth();
		}
		finally {
			metrics.setDepth(depth);
		}
	}

}
