package com.cfs.backend.raft;


import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ElectionService {
	private final RaftNode raftNode;

	private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
	private final Random random = new Random();

	@PostConstruct
	public void startElectionTimer() {
		scheduleElectionTimeout();
	}

	private void scheduleElectionTimeout() {
		long timeout = 150 + random.nextInt(150);
		scheduler.schedule(this::onElectionTimeout , timeout , TimeUnit.MILLISECONDS);
		System.out.println(raftNode.getNodeId() + "timeout = " + timeout + "ms");
	}

	private void onElectionTimeout() {
		if (raftNode.getRole() == NodeRole.LEADER) {
			return;
		}
		startElection();
	}

	private void startElection() {

		raftNode.setRole(NodeRole.CANDIDATE);
		raftNode.setCurrentTerm(raftNode.getCurrentTerm() + 1);
		raftNode.setVotedFor(raftNode.getNodeId());
		System.out.println(raftNode.getNodeId() + " became CANDIDATE " + "term=" + raftNode.getCurrentTerm());
	}

}
