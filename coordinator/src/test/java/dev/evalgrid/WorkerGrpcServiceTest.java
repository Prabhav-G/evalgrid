package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.evalgrid.proto.CompleteTaskRequest;
import dev.evalgrid.proto.CompleteTaskResponse;
import dev.evalgrid.proto.FailTaskRequest;
import dev.evalgrid.proto.FailTaskResponse;
import dev.evalgrid.proto.HeartbeatRequest;
import dev.evalgrid.proto.LeaseTasksRequest;
import dev.evalgrid.proto.Task;
import dev.evalgrid.proto.TaskRef;
import dev.evalgrid.proto.WorkerServiceGrpc;
import dev.evalgrid.proto.WorkerServiceGrpc.WorkerServiceBlockingStub;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.LocalGrpcServerPort;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.TransactionSystemException;

/** Calls the service over a real connection. */
@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WorkerGrpcServiceTest {

	@LocalGrpcServerPort
	int port;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	ManagedChannel channel;

	WorkerServiceBlockingStub worker;

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
		channel = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
		worker = WorkerServiceGrpc.newBlockingStub(channel);
	}

	@AfterEach
	void closeChannel() {
		channel.shutdownNow();
	}

	@Test
	void aTaskCanBeLeasedKeptAliveAndCompleted() {
		Task task = leaseOne();
		assertThat(task.getPayloadJson()).contains("question");
		assertThat(task.getSpecJson()).contains("fake");
		TaskRef old = task.getRef().toBuilder().setAttempt(7).build();
		assertThat(worker.heartbeat(HeartbeatRequest.newBuilder().addHeld(task.getRef()).addHeld(old).build())
			.getLostList()).containsExactly(old);

		var completion = CompleteTaskRequest.newBuilder().setRef(task.getRef()).setOutput("a\u0000b").setScore(0).build();
		assertThat(worker.completeTask(completion).getOutcome()).isEqualTo(CompleteTaskResponse.Outcome.ACCEPTED);
		assertThat(worker.completeTask(completion).getOutcome()).isEqualTo(CompleteTaskResponse.Outcome.DUPLICATE);

		assertThat(fixtures.count("results where output = 'a\uFFFDb' and score = 0")).isEqualTo(1);
	}

	@Test
	void anUnsetScoreIsStoredAsNullRatherThanZero() {
		worker.completeTask(CompleteTaskRequest.newBuilder().setRef(leaseOne().getRef()).build());

		assertThat(fixtures.count("results where score is null")).isEqualTo(1);
	}

	@Test
	void failuresAreReported() {
		var failure = FailTaskRequest.newBuilder().setRef(leaseOne().getRef()).setError("timeout").setRetryable(true);

		assertThat(worker.failTask(failure.build()).getOutcome()).isEqualTo(FailTaskResponse.Outcome.RETRYING);
		assertThat(worker.failTask(failure.build()).getOutcome()).isEqualTo(FailTaskResponse.Outcome.STALE);
	}

	@Test
	void workersAreToldHowLongLeasesLast() {
		assertThat(worker.leaseTasks(LeaseTasksRequest.newBuilder().setWorkerId("w1").setMaxTasks(1).build())
			.getLeaseMs()).isEqualTo(30_000);
	}

	@Test
	void badRequestsAreRejected() {
		assertInvalid(() -> worker.leaseTasks(LeaseTasksRequest.newBuilder().setMaxTasks(1).build()));
		assertInvalid(() -> worker.leaseTasks(LeaseTasksRequest.newBuilder().setWorkerId("w").setMaxTasks(0).build()));
		assertInvalid(() -> worker.completeTask(CompleteTaskRequest.getDefaultInstance()));
		assertInvalid(() -> worker.failTask(FailTaskRequest.getDefaultInstance()));
	}

	@Test
	void anUnreachableDatabaseMeansTryAgain() {
		var handler = new DatabaseDownHandler();

		assertThat(handler.handleException(new CannotGetJdbcConnectionException("down")).getStatus().getCode())
			.isEqualTo(Status.Code.UNAVAILABLE);
		assertThat(handler.handleException(new TransactionSystemException("rollback failed")).getStatus().getCode())
			.isEqualTo(Status.Code.UNAVAILABLE);
		assertThat(handler.handleException(new IllegalStateException("bug"))).isNull();
	}

	private Task leaseOne() {
		fixtures.insertJob(1);
		return worker.leaseTasks(LeaseTasksRequest.newBuilder().setWorkerId("w1").setMaxTasks(10).build()).getTasks(0);
	}

	private static void assertInvalid(Runnable call) {
		assertThatThrownBy(call::run).isInstanceOfSatisfying(StatusRuntimeException.class,
				error -> assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
	}

}
