package com.cfs.backend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;

import com.cfs.backend.raft.Command;
import com.cfs.backend.raft.LogEntry;
import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;
import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.Role;
import com.cfs.backend.transport.HttpTransport;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

/** Boots a single-node cluster on a random port and exercises the HTTP API and RPC JSON. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BackendApplicationTests {

	@Autowired
	private Environment environment;

	@Autowired
	private RaftNode node;

	private final HttpClient http = HttpClient.newBuilder()
			.followRedirects(HttpClient.Redirect.NEVER)
			.build();

	private String baseUrl() {
		return "http://localhost:" + environment.getProperty("local.server.port");
	}

	private void awaitLeader() throws InterruptedException {
		for (int i = 0; i < 100 && node.status().role() != Role.LEADER; i++) {
			Thread.sleep(20);
		}
		assertEquals(Role.LEADER, node.status().role());
	}

	@Test
	void putGetDeleteThroughHttp() throws Exception {
		awaitLeader();

		HttpResponse<String> put = http.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/kv"))
				.header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString("{\"key\":\"user\",\"value\":\"aman\"}"))
				.build(), HttpResponse.BodyHandlers.ofString());
		assertEquals(200, put.statusCode(), put.body());

		HttpResponse<String> get = http.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/kv/user")).build(),
				HttpResponse.BodyHandlers.ofString());
		assertEquals(200, get.statusCode());
		assertTrue(get.body().contains("\"value\":\"aman\""), get.body());

		HttpResponse<String> delete = http.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/kv/user"))
				.DELETE().build(), HttpResponse.BodyHandlers.ofString());
		assertEquals(200, delete.statusCode());

		HttpResponse<String> missing = http.send(HttpRequest.newBuilder(URI.create(baseUrl() + "/kv/user")).build(),
				HttpResponse.BodyHandlers.ofString());
		assertEquals(404, missing.statusCode());

		HttpResponse<String> status = http.send(
				HttpRequest.newBuilder(URI.create(baseUrl() + "/cluster/status")).build(),
				HttpResponse.BodyHandlers.ofString());
		assertTrue(status.body().contains("\"role\":\"LEADER\""), status.body());
	}

	@Test
	void raftRpcsRoundTripAsJson() throws Exception {
		awaitLeader();
		long term = node.status().currentTerm();
		try (HttpTransport transport = new HttpTransport(Duration.ofSeconds(2))) {
			// A stale term must be rejected, and the response must carry the current term.
			AppendEntriesResponse append = transport.appendEntries(baseUrl(), new AppendEntriesRequest(0,
					"http://stale-leader", 0, 0,
					List.of(new LogEntry(1, 0, Command.put("k", "v")), new LogEntry(2, 0, Command.delete("k"))), 0))
					.get();
			assertEquals(term, append.term());
			assertTrue(!append.success());

			RequestVoteResponse vote = transport.requestVote(baseUrl(),
					new RequestVoteRequest(0, "http://stale-candidate", 0, 0)).get();
			assertEquals(term, vote.term());
			assertTrue(!vote.voteGranted());
		}
	}
}
