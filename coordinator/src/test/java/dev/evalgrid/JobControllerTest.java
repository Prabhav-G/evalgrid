package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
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
	void setUp(@Autowired WebApplicationContext context) {
		http = MockMvcTester.from(context);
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
