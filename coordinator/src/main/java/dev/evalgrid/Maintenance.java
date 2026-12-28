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

	Maintenance(TaskStore tasks, JobStore jobs) {
		this.tasks = tasks;
		this.jobs = jobs;
	}

	@Scheduled(fixedDelay = 1000)
	void reapExpiredLeases() {
		while (tasks.reapExpired(BATCH) == BATCH) {
			// A full batch means more may be waiting.
		}
	}

	@Scheduled(fixedDelay = 1000)
	void completeFinishedJobs() {
		jobs.completeFinished();
	}

}
