package com.cfs.backend.raft;

import lombok.*;

@Data
@AllArgsConstructor
public class ClusterStatus {
	private String nodeId;
	private NodeRole role;
	private long currentTerm;
	private String leaderId;
	private long commitIndex;
}
