package com.cfs.backend.raft;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * Static configuration of one node.
 *
 * @param nodeId           this node's address as peers see it (e.g. http://localhost:8081);
 *                         used as candidateId / leaderId so followers can redirect clients
 * @param peers            addresses of the other nodes
 * @param dataDir          where term, vote, log and snapshot are persisted
 * @param electionTimeoutMin lower bound of the randomized election timeout
 * @param electionTimeoutMax upper bound (exclusive)
 * @param heartbeatInterval leader sends AppendEntries at least this often
 * @param snapshotThreshold take a snapshot after this many applied entries since the last one
 * @param maxEntriesPerRequest batch size for AppendEntries
 */
public record RaftSettings(String nodeId, List<String> peers, Path dataDir, Duration electionTimeoutMin,
		Duration electionTimeoutMax, Duration heartbeatInterval, int snapshotThreshold, int maxEntriesPerRequest) {

	public int clusterSize() {
		return peers.size() + 1;
	}

	public int majority() {
		return clusterSize() / 2 + 1;
	}
}
