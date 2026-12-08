package com.cfs.backend.web;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import com.cfs.backend.raft.NotLeaderException;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

	/** 307 keeps the method and body, so clients that follow redirects reach the leader. */
	@ExceptionHandler(NotLeaderException.class)
	public ResponseEntity<Map<String, String>> notLeader(NotLeaderException e, HttpServletRequest request) {
		if (e.leaderId() == null) {
			return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
					.body(Map.of("error", "No leader available yet, retry shortly"));
		}
		String query = request.getQueryString() == null ? "" : "?" + request.getQueryString();
		return ResponseEntity.status(HttpStatus.TEMPORARY_REDIRECT)
				.location(URI.create(e.leaderId() + request.getRequestURI() + query))
				.body(Map.of("error", "Not the leader", "leader", e.leaderId()));
	}

	@ExceptionHandler(TimeoutException.class)
	public ResponseEntity<Map<String, String>> timeout(TimeoutException e) {
		return ResponseEntity.status(HttpStatus.GATEWAY_TIMEOUT)
				.body(Map.of("error", "Write not committed in time (is a majority of nodes reachable?)"));
	}
}
