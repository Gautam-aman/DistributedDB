package com.cfs.backend.controller;

import com.cfs.backend.raft.ClusterStatus;
import com.cfs.backend.raft.RaftNode;
import lombok.Data;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/clusters")
public class ClusterController {

	private final RaftNode raftNode;

	public ClusterController(RaftNode raftNode) {
		this.raftNode = raftNode;
	}

	@GetMapping("/info")
	public RaftNode info() {
		return raftNode;
	}

	@GetMapping("/status")
	public ClusterStatus status() {
		return new ClusterStatus(
				raftNode.getNodeId(),
				raftNode.getRole(),
				raftNode.getCurrentTerm(),
				raftNode.getLeaderId(),
				raftNode.getCommitIndex()
		);
	}


}
