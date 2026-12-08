package com.cfs.backend.transport;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.InstallSnapshotRequest;
import com.cfs.backend.raft.Messages.InstallSnapshotResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;
import com.cfs.backend.raft.Transport;

import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * Sends Raft RPCs as JSON over HTTP. Every call has a short timeout and runs on its
 * own virtual thread, so one slow or dead peer never delays the others.
 */
public class HttpTransport implements Transport, AutoCloseable {

	private final RestClient client;
	private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

	public HttpTransport(Duration timeout) {
		HttpClient httpClient = HttpClient.newBuilder()
				.version(HttpClient.Version.HTTP_1_1)
				.connectTimeout(timeout)
				.build();
		JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(httpClient);
		factory.setReadTimeout(timeout);
		this.client = RestClient.builder().requestFactory(factory).build();
	}

	@Override
	public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
		return post(peer, "/raft/request-vote", request, RequestVoteResponse.class);
	}

	@Override
	public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
		return post(peer, "/raft/append-entries", request, AppendEntriesResponse.class);
	}

	@Override
	public CompletableFuture<InstallSnapshotResponse> installSnapshot(String peer, InstallSnapshotRequest request) {
		return post(peer, "/raft/install-snapshot", request, InstallSnapshotResponse.class);
	}

	private <T> CompletableFuture<T> post(String peer, String path, Object body, Class<T> responseType) {
		return CompletableFuture.supplyAsync(() -> client.post()
				.uri(peer + path)
				.contentType(MediaType.APPLICATION_JSON)
				.body(body)
				.retrieve()
				.body(responseType), executor);
	}

	@Override
	public void close() {
		executor.shutdownNow();
	}
}
