package com.cfs.backend.web;

import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.InstallSnapshotRequest;
import com.cfs.backend.raft.Messages.InstallSnapshotResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;
import com.cfs.backend.raft.RaftNode;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Node-to-node Raft RPC endpoints. */
@RestController
@RequestMapping("/raft")
public class RaftRpcController {

	private final RaftNode node;

	public RaftRpcController(RaftNode node) {
		this.node = node;
	}

	@PostMapping("/request-vote")
	public RequestVoteResponse requestVote(@RequestBody RequestVoteRequest request) {
		return node.handleRequestVote(request);
	}

	@PostMapping("/append-entries")
	public AppendEntriesResponse appendEntries(@RequestBody AppendEntriesRequest request) {
		return node.handleAppendEntries(request);
	}

	@PostMapping("/install-snapshot")
	public InstallSnapshotResponse installSnapshot(@RequestBody InstallSnapshotRequest request) {
		return node.handleInstallSnapshot(request);
	}
}
