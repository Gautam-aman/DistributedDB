package com.cfs.backend.raft;

import java.util.concurrent.CompletableFuture;

import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.InstallSnapshotRequest;
import com.cfs.backend.raft.Messages.InstallSnapshotResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;

/**
 * Sends Raft RPCs to a peer. Implementations must complete exceptionally (or never
 * block forever) when the peer is unreachable; the node treats that as a lost message.
 * HTTP in production, in-memory in tests.
 */
public interface Transport {

	CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request);

	CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request);

	CompletableFuture<InstallSnapshotResponse> installSnapshot(String peer, InstallSnapshotRequest request);
}
