package dev.evalgrid;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import tools.jackson.databind.JsonNode;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
class JobController {

	private static final int MAX_ITEMS = 50_000;

	private static final int MAX_KEY_LENGTH = 200;

	/** A worker is sent up to 100 tasks at once, each with its item and spec. */
	private static final int MAX_JSON_LENGTH = 1_000_000;

	private final JobStore jobs;

	JobController(JobStore jobs) {
		this.jobs = jobs;
	}

	record SubmitRequest(JsonNode spec, JsonNode items) {
	}

	record JobList(List<Job> jobs) {
	}

	record ResultPage(List<ItemResult> results, Integer nextAfter) {
	}

	/** Returns 201 for a new job, or 200 if the same job was already submitted with this key. */
	@PostMapping
	ResponseEntity<JobProgress> submit(@RequestHeader("Idempotency-Key") String key,
			@RequestBody SubmitRequest request) {
		require(!key.isBlank() && key.length() <= MAX_KEY_LENGTH,
				"Idempotency-Key must be 1 to " + MAX_KEY_LENGTH + " characters");
		checkSpec(request.spec());
		checkItems(request.items());
		Submission submission;
		try {
			submission = jobs.submit(key, storable(request.spec()), storable(request.items()));
		}
		catch (DataIntegrityViolationException error) {
			// For example a NUL character or a huge number, which are valid JSON.
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "the job contains a value that can't be stored",
					error);
		}
		return switch (submission.outcome()) {
			case CREATED -> ResponseEntity.created(URI.create("/jobs/" + submission.jobId()))
				.body(find(submission.jobId()));
			case REPEATED -> ResponseEntity.ok(find(submission.jobId()));
			case KEY_REUSED -> throw new ResponseStatusException(HttpStatus.CONFLICT,
					"this Idempotency-Key was already used for a different job");
		};
	}

	@GetMapping("/{id}")
	JobProgress find(@PathVariable UUID id) {
		return jobs.progress(id).orElseThrow(() -> notFound(id));
	}

	@GetMapping
	JobList list(@RequestParam(defaultValue = "50") int limit) {
		checkLimit(limit, 200);
		return new JobList(jobs.latest(limit));
	}

	/** Safe to repeat. Returns 409 if the job had already completed. */
	@PostMapping("/{id}/cancel")
	JobProgress cancel(@PathVariable UUID id) {
		boolean cancelled = jobs.cancel(id);
		JobProgress progress = find(id);
		if (!cancelled && !progress.job().state().equals("CANCELLED")) {
			throw new ResponseStatusException(HttpStatus.CONFLICT, "the job has already completed");
		}
		return progress;
	}

	/** Pages through items in dataset order. Pass {@code nextAfter} back as {@code after} until it is null. */
	@GetMapping("/{id}/results")
	ResultPage results(@PathVariable UUID id, @RequestParam(defaultValue = "-1") int after,
			@RequestParam(defaultValue = "100") int limit) {
		checkLimit(limit, 1000);
		List<ItemResult> results = jobs.results(id, after, limit);
		if (results.isEmpty()) {
			find(id); // 404 if there is no such job
		}
		return new ResultPage(results, results.size() < limit ? null : results.getLast().index());
	}

	private static void checkLimit(int limit, int max) {
		require(limit >= 1 && limit <= max, "limit must be between 1 and " + max);
	}

	/** Checks only the shape. Workers know which models and scorers exist. */
	private static void checkSpec(JsonNode spec) {
		require(spec != null && spec.isObject(), "spec must be an object");
		require(spec.toString().length() <= MAX_JSON_LENGTH, "spec must be at most " + MAX_JSON_LENGTH + " characters");
		require(spec.path("model").path("backend").isString(), "spec.model.backend must be a string");
		require(spec.path("prompt").isString(), "spec.prompt must be a string");
		require(spec.path("scorer").isString(), "spec.scorer must be a string");
	}

	private static void checkItems(JsonNode items) {
		require(items != null && items.isArray() && !items.isEmpty() && items.size() <= MAX_ITEMS,
				"items must be an array of 1 to " + MAX_ITEMS + " objects");
		for (int i = 0; i < items.size(); i++) {
			require(items.get(i).isObject(), "items[" + i + "] must be an object");
			require(items.get(i).toString().length() <= MAX_JSON_LENGTH,
					"items[" + i + "] must be at most " + MAX_JSON_LENGTH + " characters");
		}
	}

	/** Half of a surrogate pair is allowed in JSON, but the database would silently get a "?" instead. */
	private static String storable(JsonNode json) {
		String text = json.toString();
		require(StandardCharsets.UTF_8.newEncoder().canEncode(text), "the job contains text that is not valid Unicode");
		return text;
	}

	private static void require(boolean condition, String message) {
		if (!condition) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
		}
	}

	private static ResponseStatusException notFound(UUID id) {
		return new ResponseStatusException(HttpStatus.NOT_FOUND, "no job with id " + id);
	}

}
