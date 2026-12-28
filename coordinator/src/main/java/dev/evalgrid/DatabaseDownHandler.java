package dev.evalgrid;

import io.grpc.Status;
import io.grpc.StatusException;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.grpc.server.exception.GrpcExceptionHandler;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

/**
 * Tells workers to try again when Postgres can't be reached, instead of reporting an unknown error.
 * If the connection drops partway through a transaction, Spring reports the failed commit or
 * rollback instead, so those count too.
 */
@Component
class DatabaseDownHandler implements GrpcExceptionHandler {

	@Override
	public StatusException handleException(Throwable error) {
		if (error instanceof DataAccessResourceFailureException || error instanceof TransientDataAccessException
				|| error instanceof TransactionException) {
			return Status.UNAVAILABLE.withDescription("database unavailable").withCause(error).asException();
		}
		return null;
	}

}
