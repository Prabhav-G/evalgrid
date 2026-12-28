package dev.evalgrid;

import dev.evalgrid.proto.CompleteTaskRequest;
import dev.evalgrid.proto.CompleteTaskResponse;
import dev.evalgrid.proto.FailTaskRequest;
import dev.evalgrid.proto.FailTaskResponse;
import dev.evalgrid.proto.HeartbeatRequest;
import dev.evalgrid.proto.HeartbeatResponse;
import dev.evalgrid.proto.LeaseTasksRequest;
import dev.evalgrid.proto.LeaseTasksResponse;
import dev.evalgrid.proto.Task;
import dev.evalgrid.proto.TaskRef;
import dev.evalgrid.proto.WorkerServiceGrpc.WorkerServiceImplBase;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.grpc.server.service.GrpcService;

/** Translates worker calls to and from {@link TaskStore}, which holds all the rules. */
@GrpcService
class WorkerGrpcService extends WorkerServiceImplBase {

	private static final Logger log = LoggerFactory.getLogger(WorkerGrpcService.class);

	private static final int MAX_LEASE = 100;

	private final TaskStore store;

	WorkerGrpcService(TaskStore store) {
		this.store = store;
	}

	@Override
	public void leaseTasks(LeaseTasksRequest request, StreamObserver<LeaseTasksResponse> reply) {
		require(!request.getWorkerId().isBlank(), "worker_id is required");
		require(request.getMaxTasks() >= 1 && request.getMaxTasks() <= MAX_LEASE,
				"max_tasks must be between 1 and " + MAX_LEASE);
		var response = LeaseTasksResponse.newBuilder().setLeaseMs((int) store.leaseDuration().toMillis());
		for (LeasedTask task : store.lease(request.getWorkerId(), request.getMaxTasks())) {
			response.addTasks(Task.newBuilder()
				.setRef(TaskRef.newBuilder().setTaskId(task.id()).setAttempt(task.attempt()))
				.setPayloadJson(task.payload())
				.setSpecJson(task.spec()));
		}
		send(reply, response.build());
	}

	@Override
	public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatResponse> reply) {
		var held = request.getHeldList().stream().map(ref -> new TaskAttempt(ref.getTaskId(), ref.getAttempt())).toList();
		var response = HeartbeatResponse.newBuilder();
		for (TaskAttempt lost : store.heartbeat(held)) {
			response.addLost(TaskRef.newBuilder().setTaskId(lost.taskId()).setAttempt(lost.attempt()));
		}
		send(reply, response.build());
	}

	@Override
	public void completeTask(CompleteTaskRequest request, StreamObserver<CompleteTaskResponse> reply) {
		require(request.hasRef(), "ref is required");
		TaskResult result = new TaskResult(storable(request.getOutput()),
				request.hasScore() ? request.getScore() : null, request.getLatencyMs());
		CompleteOutcome outcome = store.complete(request.getRef().getTaskId(), request.getRef().getAttempt(), result);
		if (outcome == CompleteOutcome.STALE) {
			log.info("discarded late result for task {} attempt {}", request.getRef().getTaskId(),
					request.getRef().getAttempt());
		}
		send(reply, CompleteTaskResponse.newBuilder().setOutcome(switch (outcome) {
			case ACCEPTED -> CompleteTaskResponse.Outcome.ACCEPTED;
			case DUPLICATE -> CompleteTaskResponse.Outcome.DUPLICATE;
			case STALE -> CompleteTaskResponse.Outcome.STALE;
		}).build());
	}

	@Override
	public void failTask(FailTaskRequest request, StreamObserver<FailTaskResponse> reply) {
		require(request.hasRef(), "ref is required");
		FailOutcome outcome = store.fail(request.getRef().getTaskId(), request.getRef().getAttempt(),
				storable(request.getError()), request.getRetryable());
		send(reply, FailTaskResponse.newBuilder().setOutcome(switch (outcome) {
			case RETRYING -> FailTaskResponse.Outcome.RETRYING;
			case DEAD -> FailTaskResponse.Outcome.DEAD;
			case STALE -> FailTaskResponse.Outcome.STALE;
		}).build());
	}

	/** Postgres text can't hold NUL characters, and a model may produce them. */
	private static String storable(String text) {
		return text.replace('\u0000', '\uFFFD');
	}

	private static void require(boolean condition, String message) {
		if (!condition) {
			throw Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
		}
	}

	private static <T> void send(StreamObserver<T> reply, T message) {
		reply.onNext(message);
		reply.onCompleted();
	}

}
