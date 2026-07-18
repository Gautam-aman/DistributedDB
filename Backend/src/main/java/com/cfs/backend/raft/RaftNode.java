package com.cfs.backend.raft;

import lombok.Data;

import org.springframework.stereotype.Component;

@Data
@Component
public class RaftNode {

	private String nodeId;
	private NodeRole role;
	private long currentTerm;
	private String leaderId;
	private String votedFor;

	private volatile long lastHeartbeatTime;
	private volatile long commitIndex = 0 ;
	private volatile boolean electionInProgress;
}
