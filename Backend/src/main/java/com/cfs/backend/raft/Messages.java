package com.cfs.backend.raft;

import java.util.List;
import java.util.Map;

/** Raft RPC messages (Raft paper, Figure 2). */
public final class Messages {

	private Messages() {
	}

	public record RequestVoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
	}

	public record RequestVoteResponse(long term, boolean voteGranted) {
	}

	/** Empty {@code entries} = heartbeat. */
	public record AppendEntriesRequest(long term, String leaderId, long prevLogIndex, long prevLogTerm,
			List<LogEntry> entries, long leaderCommit) {
	}

	/**
	 * On success, {@code matchIndex} is the last index known to match the leader.
	 * On failure, {@code conflictIndex} tells the leader where to resume, so it can
	 * skip a whole conflicting term instead of stepping back one entry at a time.
	 */
	public record AppendEntriesResponse(long term, boolean success, long matchIndex, long conflictIndex) {
	}

	public record InstallSnapshotRequest(long term, String leaderId, long lastIncludedIndex, long lastIncludedTerm,
			Map<String, String> data) {
	}

	public record InstallSnapshotResponse(long term) {
	}
}
