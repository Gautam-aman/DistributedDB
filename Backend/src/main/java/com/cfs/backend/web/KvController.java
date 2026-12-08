package com.cfs.backend.web;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import com.cfs.backend.config.RaftProperties;
import com.cfs.backend.raft.Command;
import com.cfs.backend.raft.RaftNode;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Client API. Writes and reads go to the leader; followers answer 307 with the
 * leader's address (see ApiExceptionHandler). A write returns only after it is
 * committed on a majority and applied.
 */
@RestController
@RequestMapping("/kv")
public class KvController {

	public record PutRequest(String key, String value) {
	}

	private final RaftNode node;
	private final Duration writeTimeout;

	public KvController(RaftNode node, RaftProperties properties) {
		this.node = node;
		this.writeTimeout = properties.writeTimeout();
	}

	@PostMapping
	public ResponseEntity<Map<String, String>> put(@RequestBody PutRequest request) throws TimeoutException {
		if (request.key() == null || request.key().isBlank()) {
			return ResponseEntity.badRequest().body(Map.of("error", "key is required"));
		}
		node.submit(Command.put(request.key(), request.value()), writeTimeout);
		return ResponseEntity.ok(Map.of("key", request.key(), "status", "committed"));
	}

	@GetMapping("/{key}")
	public ResponseEntity<Map<String, String>> get(@PathVariable("key") String key) {
		String value = node.read(key);
		if (value == null) {
			return ResponseEntity.notFound().build();
		}
		return ResponseEntity.ok(Map.of("key", key, "value", value));
	}

	@DeleteMapping("/{key}")
	public ResponseEntity<Map<String, String>> delete(@PathVariable("key") String key) throws TimeoutException {
		node.submit(Command.delete(key), writeTimeout);
		return ResponseEntity.ok(Map.of("key", key, "status", "deleted"));
	}
}
