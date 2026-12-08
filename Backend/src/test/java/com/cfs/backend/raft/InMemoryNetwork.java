package com.cfs.backend.raft;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.InstallSnapshotRequest;
import com.cfs.backend.raft.Messages.InstallSnapshotResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;

/** Test network: delivers RPCs between in-process nodes and can cut nodes off. */
class InMemoryNetwork {

	private final Map<String, RaftNode> nodes = new ConcurrentHashMap<>();
	private final Set<String> isolated = ConcurrentHashMap.newKeySet();
	private final Executor delivery = CompletableFuture.delayedExecutor(1, TimeUnit.MILLISECONDS);
	private final Executor timeout = CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS);

	void register(String id, RaftNode node) {
		nodes.put(id, node);
	}

	void isolate(String id) {
		isolated.add(id);
	}

	void heal(String id) {
		isolated.remove(id);
	}

	Transport transportFor(String from) {
		return new Transport() {
			@Override
			public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
				return call(from, peer, () -> nodes.get(peer).handleRequestVote(request));
			}

			@Override
			public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
				return call(from, peer, () -> nodes.get(peer).handleAppendEntries(request));
			}

			@Override
			public CompletableFuture<InstallSnapshotResponse> installSnapshot(String peer,
					InstallSnapshotRequest request) {
				return call(from, peer, () -> nodes.get(peer).handleInstallSnapshot(request));
			}
		};
	}

	private <T> CompletableFuture<T> call(String from, String to, Supplier<T> handler) {
		if (isolated.contains(from) || isolated.contains(to) || !nodes.containsKey(to)) {
			CompletableFuture<T> lost = new CompletableFuture<>();
			timeout.execute(() -> lost.completeExceptionally(new RuntimeException("unreachable: " + to)));
			return lost;
		}
		return CompletableFuture.supplyAsync(() -> {
			if (isolated.contains(from) || isolated.contains(to)) {
				throw new RuntimeException("unreachable: " + to);
			}
			return handler.get();
		}, delivery);
	}
}
