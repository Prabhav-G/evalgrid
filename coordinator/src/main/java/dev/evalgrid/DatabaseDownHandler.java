package dev.evalgrid;

import io.grpc.Status;
import io.grpc.StatusException;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.grpc.server.exception.GrpcExceptionHandler;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;

/** Tells workers to try again when Postgres can't be reached, instead of reporting an unknown error. */
@Component
class DatabaseDownHandler implements GrpcExceptionHandler {

	@Override
	public StatusException handleException(Throwable error) {
		if (error instanceof DataAccessResourceFailureException || error instanceof TransientDataAccessException
				|| error instanceof CannotCreateTransactionException) {
			return Status.UNAVAILABLE.withDescription("database unavailable").withCause(error).asException();
		}
		return null;
	}

}
