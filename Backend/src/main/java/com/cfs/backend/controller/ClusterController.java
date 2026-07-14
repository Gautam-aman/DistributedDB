package com.cfs.backend.controller;

import com.cfs.backend.raft.RaftNode;
import lombok.Data;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.GetMapping;

@Data
public class ClusterController {

	private final RaftNode raftNode;

	public ClusterController(RaftNode raftNode) {
		this.raftNode = raftNode;
	}

	@GetMapping("/cluster/info")
	public RaftNode info() {
		return raftNode;
	}


}
