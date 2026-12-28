package dev.evalgrid;

import java.net.URI;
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
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
class JobController {

	private static final int MAX_ITEMS = 50_000;

	private static final int MAX_KEY_LENGTH = 200;

	private final JobStore jobs;

	JobController(JobStore jobs) {
		this.jobs = jobs;
	}

	record SubmitRequest(JsonNode spec, JsonNode items) {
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
			submission = jobs.submit(key, request.spec().toString(), request.items().toString());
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

	/** Checks only the shape. Workers know which models and scorers exist. */
	private static void checkSpec(JsonNode spec) {
		require(spec != null && spec.isObject(), "spec must be an object");
		require(spec.path("model").path("backend").isString(), "spec.model.backend must be a string");
		require(spec.path("prompt").isString(), "spec.prompt must be a string");
		require(spec.path("scorer").isString(), "spec.scorer must be a string");
	}

	private static void checkItems(JsonNode items) {
		require(items != null && items.isArray() && !items.isEmpty() && items.size() <= MAX_ITEMS,
				"items must be an array of 1 to " + MAX_ITEMS + " objects");
		for (int i = 0; i < items.size(); i++) {
			require(items.get(i).isObject(), "items[" + i + "] must be an object");
		}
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
