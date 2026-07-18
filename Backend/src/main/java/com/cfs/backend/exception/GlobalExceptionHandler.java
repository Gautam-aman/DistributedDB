package com.cfs.backend.exception;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {
	@ExceptionHandler(NotLeaderException.class)
	public ResponseEntity<String> notLeader() {
		return ResponseEntity
				.status(HttpStatus.BAD_REQUEST)
				.body("Request must be sent to leader");
	}
}
