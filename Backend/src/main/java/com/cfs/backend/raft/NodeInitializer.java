package com.cfs.backend.raft;


import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@Component
public class NodeInitializer {

	private final RaftNode raftNode;
	private final ClusterConfig clusterConfig;

	public NodeInitializer(RaftNode raftNode, ClusterConfig config) {
		this.raftNode = raftNode;
		this.clusterConfig = config;
	}


	@PostConstruct
	public void init(){
		raftNode.setNodeId(clusterConfig.getNodeId());
		raftNode.setRole(NodeRole.FOLLOWER);
		raftNode.setCurrentTerm(0);
		raftNode.setLastHeartbeatTime(System.currentTimeMillis());
		System.out.println("Started Node: " + raftNode.getNodeId());
	}



}
