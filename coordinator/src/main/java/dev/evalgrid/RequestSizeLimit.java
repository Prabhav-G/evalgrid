package dev.evalgrid;

import java.io.IOException;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.util.unit.DataSize;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Refuses requests that are too large before reading them. A job is held in memory while it is
 * saved, so one huge request could otherwise use up the memory that every other call needs.
 */
@Component
class RequestSizeLimit extends OncePerRequestFilter {

	private final DataSize max;

	RequestSizeLimit(@Value("${evalgrid.max-request-size}") DataSize max) {
		this.max = max;
	}

	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException {
		if (request.getContentLengthLong() > max.toBytes()) {
			response.sendError(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE,
					"requests can be at most " + max.toMegabytes() + " MB");
		}
		else if (request.getHeader("Transfer-Encoding") != null) {
			response.sendError(HttpServletResponse.SC_LENGTH_REQUIRED, "send a Content-Length");
		}
		else {
			chain.doFilter(request, response);
		}
	}

}
