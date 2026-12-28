package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.jayway.jsonpath.JsonPath;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.context.WebApplicationContext;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class JobControllerTest {

	private static final String SPEC = """
			{"model": {"backend": "fake"}, "prompt": "{question}", "scorer": "exact"}""";

	private static final String JOB = """
			{"spec": %s, "items": [{"question": "a", "answer": "a"}, {"question": "b", "answer": "x"}]}"""
		.formatted(SPEC);

	@Autowired
	TaskStore store;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	MockMvcTester http;

	@BeforeEach
	void setUp(@Autowired WebApplicationContext context, @Autowired RequestSizeLimit sizeLimit) {
		http = MockMvcTester.from(context, builder -> builder.addFilters(sizeLimit).build());
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
	}

	@Test
	void submittingCreatesOneTaskPerItem() {
		MvcTestResult response = submit("k1", JOB);

		assertThat(response).hasStatus(201).hasHeader("Location", "/jobs/" + id(response));
		assertThat(response).bodyJson().isLenientlyEqualTo("""
				{"job": {"state": "RUNNING", "finishedAt": null, "spec": %s},
				 "tasks": {"total": 2, "pending": 2, "running": 0, "succeeded": 0, "dead": 0, "cancelled": 0},
				 "meanScore": null}""".formatted(SPEC));
		assertThat(jdbc.sql("select payload ->> 'question' from tasks order by item_index").query(String.class).list())
			.containsExactly("a", "b");
	}

	@Test
	void repeatingASubmissionReturnsTheSameJob() {
		String id = id(submit("k1", JOB));

		MvcTestResult repeat = submit("k1", JOB.replace("\"question\": \"a\", \"answer\": \"a\"",
				"\"answer\":\"a\",   \"question\":\"a\""));

		assertThat(repeat).hasStatus(200);
		assertThat(id(repeat)).isEqualTo(id);
		assertThat(fixtures.count("tasks")).isEqualTo(2);
	}

	@Test
	void aKeyCannotBeReusedForADifferentJob() {
		submit("k1", JOB);

		assertThat(submit("k1", JOB.replace("exact", "other"))).hasStatus(409);
		assertThat(submit("k1", JOB.replace("\"x\"", "\"y\""))).hasStatus(409);
		assertThat(fixtures.count("jobs")).isEqualTo(1);
	}

	@Test
	void simultaneousRepeatsCreateOneJob() throws Exception {
		List<Future<MvcTestResult>> responses = new ArrayList<>();
		try (var pool = Executors.newFixedThreadPool(16)) {
			for (int i = 0; i < 16; i++) {
				responses.add(pool.submit(() -> submit("k1", JOB)));
			}
		}

		List<Integer> statuses = new ArrayList<>();
		for (var response : responses) {
			statuses.add(response.get().getResponse().getStatus());
		}
		assertThat(statuses).containsOnlyOnce(201).containsOnly(200, 201);
		assertThat(fixtures.count("jobs")).isEqualTo(1);
		assertThat(fixtures.count("tasks")).isEqualTo(2);
	}

	@ParameterizedTest
	@ValueSource(strings = { "not json", "{}", "{\"spec\": SPEC}", "{\"spec\": SPEC, \"items\": []}",
			"{\"spec\": SPEC, \"items\": [1]}", "{\"spec\": {\"model\": \"fake\"}, \"items\": [{}]}",
			"{\"spec\": SPEC, \"items\": [{\"question\": \"\\u0000\"}]}" })
	void badJobsAreRejected(String body) {
		assertThat(submit("k1", body.replace("SPEC", SPEC))).hasStatus(400)
			.hasContentType(MediaType.APPLICATION_PROBLEM_JSON);
		assertThat(fixtures.count("jobs")).isZero();
	}

	@Test
	void anIdempotencyKeyIsRequired() {
		assertThat(http.post().uri("/jobs").contentType(MediaType.APPLICATION_JSON).content(JOB)).hasStatus(400);
		assertThat(submit(" ", JOB)).hasStatus(400);
	}

	@Test
	void numbersAreStoredExactly() {
		String item = "{\"a\": 0.12345678901234567890123, \"b\": 1.10, \"c\": 1e30}";

		assertThat(submit("k1", "{\"spec\": %s, \"items\": [%s]}".formatted(SPEC, item))).hasStatus(201);

		assertThat(jdbc.sql("select payload = cast(? as jsonb) and payload::text like '%1.10%' from tasks")
			.param(item)
			.query(Boolean.class)
			.single()).isTrue();
	}

	@Test
	void anOversizedItemIsRejected() {
		String item = "{\"doc\": \"%s\"}".formatted("x".repeat(1_000_000));

		assertThat(submit("k1", "{\"spec\": %s, \"items\": [%s]}".formatted(SPEC, item))).hasStatus(400);
	}

	@Test
	void anOversizedRequestIsRefusedBeforeItIsRead() {
		assertThat(http.post().uri("/jobs").header("Idempotency-Key", "k1").content(new byte[33 * 1024 * 1024]).exchange())
			.hasStatus(413);
	}

	@Test
	void brokenUnicodeIsRejected() {
		assertThat(submit("k1", "{\"spec\": %s, \"items\": [{\"q\": \"\\ud83d\"}]}".formatted(SPEC))).hasStatus(400);
		assertThat(fixtures.count("jobs")).isZero();
	}

	@Test
	void progressCountsTasksAndAveragesScores() {
		String id = id(submit("k1", JOB));
		List<LeasedTask> leased = store.lease("w1", 2);
		store.complete(leased.get(0).id(), 1, new TaskResult("a", 1.0, 5));
		store.fail(leased.get(1).id(), 1, "bad input", false);

		assertThat(http.get().uri("/jobs/" + id)).hasStatusOk().bodyJson().isLenientlyEqualTo("""
				{"tasks": {"total": 2, "succeeded": 1, "dead": 1}, "meanScore": 1.0}""");
	}

	@Test
	void anUnknownJobIsNotFound() {
		assertThat(http.get().uri("/jobs/" + UUID.randomUUID())).hasStatus(404);
		assertThat(http.get().uri("/jobs/nonsense")).hasStatus(400);
	}

	@Test
	void jobsAreListedNewestFirst() {
		String first = id(submit("k1", JOB));
		String second = id(submit("k2", JOB));

		assertThat(http.get().uri("/jobs")).hasStatusOk().bodyJson().extractingPath("$.jobs[*].id")
			.isEqualTo(List.of(second, first));
		assertThat(http.get().uri("/jobs?limit=1")).bodyJson().extractingPath("$.jobs[*].id")
			.isEqualTo(List.of(second));
		assertThat(http.get().uri("/jobs?limit=0")).hasStatus(400);
	}

	@Test
	void cancellingCanBeRepeated() {
		String id = id(submit("k1", JOB));

		for (int i = 0; i < 2; i++) {
			assertThat(http.post().uri("/jobs/" + id + "/cancel")).hasStatusOk().bodyJson().isLenientlyEqualTo("""
					{"job": {"state": "CANCELLED"}, "tasks": {"cancelled": 2}}""");
		}
	}

	@Test
	void aCompletedOrUnknownJobCannotBeCancelled(@Autowired JobStore jobs) {
		String id = id(submit("k1", JOB));
		for (LeasedTask task : store.lease("w1", 2)) {
			store.complete(task.id(), 1, new TaskResult("a", 1.0, 5));
		}
		jobs.completeFinished();

		assertThat(http.post().uri("/jobs/" + id + "/cancel")).hasStatus(409);
		assertThat(http.post().uri("/jobs/" + UUID.randomUUID() + "/cancel")).hasStatus(404);
	}

	@Test
	void resultsArePagedInDatasetOrder() {
		String id = id(submit("k1", JOB));
		submit("k2", JOB);
		LeasedTask first = store.lease("w1", 1).getFirst();
		store.complete(first.id(), 1, new TaskResult("a", 1.0, 5));
		LeasedTask second = store.lease("w1", 1).getFirst();
		store.fail(second.id(), 1, "bad input", false);

		assertThat(http.get().uri("/jobs/" + id + "/results?limit=1")).bodyJson().isStrictlyEqualTo("""
				{"results": [{"index": 0, "state": "SUCCEEDED", "attempts": 1, "output": "a", "score": 1.0,
				  "latencyMs": 5, "lastError": null, "item": {"question": "a", "answer": "a"}}], "nextAfter": 0}""");
		assertThat(http.get().uri("/jobs/" + id + "/results?after=0")).bodyJson().isStrictlyEqualTo("""
				{"results": [{"index": 1, "state": "DEAD", "attempts": 1, "output": null, "score": null,
				  "latencyMs": null, "lastError": "bad input", "item": {"question": "b", "answer": "x"}}],
				 "nextAfter": null}""");
		assertThat(http.get().uri("/jobs/" + UUID.randomUUID() + "/results")).hasStatus(404);
	}

	@Test
	void anUnreachableDatabaseMeansTryAgain() {
		JobStore broken = mock(JobStore.class);
		when(broken.latest(anyInt())).thenThrow(new CannotGetJdbcConnectionException("down"))
			.thenThrow(new TransactionSystemException("rollback failed"));
		MockMvcTester http = MockMvcTester.of(List.of(new JobController(broken)),
				builder -> builder.setControllerAdvice(new DatabaseDownAdvice()).build());

		assertThat(http.get().uri("/jobs")).hasStatus(503);
		assertThat(http.get().uri("/jobs")).hasStatus(503);
	}

	private MvcTestResult submit(String key, String body) {
		return http.post().uri("/jobs").header("Idempotency-Key", key).contentType(MediaType.APPLICATION_JSON)
			.content(body).exchange();
	}

	private static String id(MvcTestResult response) {
		try {
			return JsonPath.read(response.getResponse().getContentAsString(), "$.job.id");
		}
		catch (java.io.UnsupportedEncodingException error) {
			throw new IllegalStateException(error);
		}
	}

}
