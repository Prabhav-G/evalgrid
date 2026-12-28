package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.TimeUnit;

import dev.evalgrid.proto.CompleteTaskRequest;
import dev.evalgrid.proto.FailTaskRequest;
import dev.evalgrid.proto.LeaseTasksRequest;
import dev.evalgrid.proto.TaskRef;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TaskMetricsTest {

	@Autowired
	TaskStore store;

	@Autowired
	JobStore jobs;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	final SimpleMeterRegistry registry = new SimpleMeterRegistry();

	WorkerGrpcService service;

	Maintenance maintenance;

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
		TaskMetrics metrics = new TaskMetrics(registry);
		service = new WorkerGrpcService(store, metrics);
		maintenance = new Maintenance(store, jobs, metrics);
	}

	@Test
	void eachOutcomeIsCounted() {
		fixtures.insertJob(5);
		service.leaseTasks(LeaseTasksRequest.newBuilder().setWorkerId("w1").setMaxTasks(4).build(), ignore());
		var held = jdbc.sql("select id from tasks where state = 'RUNNING' order by id").query(Long.class).list();

		var completion = CompleteTaskRequest.newBuilder().setRef(ref(held.get(0))).setLatencyMs(250).build();
		service.completeTask(completion, ignore());
		service.completeTask(completion, ignore());
		service.failTask(FailTaskRequest.newBuilder().setRef(ref(held.get(1))).setRetryable(true).build(), ignore());
		service.failTask(FailTaskRequest.newBuilder().setRef(ref(held.get(2))).build(), ignore());
		fixtures.expireLease(held.get(3));
		maintenance.reapExpiredLeases();

		assertThat(count("evalgrid.tasks.leased")).isEqualTo(4);
		assertThat(count("evalgrid.tasks.completed", "outcome", "accepted")).isEqualTo(1);
		assertThat(count("evalgrid.tasks.completed", "outcome", "duplicate")).isEqualTo(1);
		assertThat(count("evalgrid.tasks.completed", "outcome", "stale")).isZero();
		assertThat(count("evalgrid.tasks.failed", "outcome", "retrying")).isEqualTo(1);
		assertThat(count("evalgrid.tasks.failed", "outcome", "dead")).isEqualTo(1);
		assertThat(count("evalgrid.leases.expired")).isEqualTo(1);
		// The duplicate is not timed again.
		assertThat(registry.get("evalgrid.task.duration").timer().count()).isEqualTo(1);
		assertThat(registry.get("evalgrid.task.duration").timer().totalTime(TimeUnit.MILLISECONDS)).isEqualTo(250);
	}

	@Test
	void queueDepthSeparatesReadyWaitingAndRunning() {
		assertThat(depth("ready")).isNaN();
		fixtures.insertJob(6);
		LeasedTask failing = store.lease("w1", 1).getFirst();
		store.fail(failing.id(), failing.attempt(), "timeout", true);
		store.lease("w1", 2);

		maintenance.measureQueue();

		assertThat(depth("ready")).isEqualTo(3);
		assertThat(depth("waiting")).isEqualTo(1);
		assertThat(depth("running")).isEqualTo(2);
	}

	private double count(String name, String... tags) {
		return registry.get(name).tags(tags).counter().count();
	}

	private double depth(String state) {
		return registry.get("evalgrid.queue.tasks").tag("state", state).gauge().value();
	}

	private static TaskRef ref(long task) {
		return TaskRef.newBuilder().setTaskId(task).setAttempt(1).build();
	}

	private static <T> StreamObserver<T> ignore() {
		return new StreamObserver<>() {
			@Override
			public void onNext(T value) {
			}

			@Override
			public void onError(Throwable error) {
				throw new AssertionError(error);
			}

			@Override
			public void onCompleted() {
			}
		};
	}

}
