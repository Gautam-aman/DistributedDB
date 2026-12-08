package com.cfs.backend.raft;

public record ClusterStatus(String nodeId, Role role, long currentTerm, String votedFor, String leaderId,
		long commitIndex, long lastApplied, long lastLogIndex, long lastLogTerm, long snapshotIndex, int keys) {
}
