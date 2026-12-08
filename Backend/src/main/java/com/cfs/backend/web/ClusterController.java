package com.cfs.backend.web;

import com.cfs.backend.raft.ClusterStatus;
import com.cfs.backend.raft.RaftNode;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ClusterController {

	private final RaftNode node;

	public ClusterController(RaftNode node) {
		this.node = node;
	}

	@GetMapping("/cluster/status")
	public ClusterStatus status() {
		return node.status();
	}
}
