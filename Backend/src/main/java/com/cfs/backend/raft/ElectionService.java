package com.cfs.backend.raft;


import java.util.Random;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import com.cfs.backend.config.AppConfig;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.w3c.dom.Node;

import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
@RequiredArgsConstructor
public class ElectionService {
	private final RaftNode raftNode;

	private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
	private final Random random = new Random();
	private final RestTemplate restTemplate = new RestTemplate();
	private final ClusterConfig clusterConfig;
	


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
		int votes = 1;

		System.out.println(raftNode.getNodeId() + " started election term=" + raftNode.getCurrentTerm());

		for(String peerPerson : clusterConfig.getPeers()) {
			try{
				VoteRequest request = VoteRequest
						.builder()
						.term(raftNode.getCurrentTerm())
						.candidateId(raftNode.getNodeId())
						.build();

				VoteResponse response = restTemplate.postForObject(
						peerPerson + "/raft/request-vote",
						request,
						VoteResponse.class
				);

				if (response != null && response.isVoteGranted()) {
					votes += 1;
				}

			}
			catch(Exception ignored){}
		}

		int majority = ((clusterConfig.getPeers().size()+1)/2+ 1);
		if (votes >= majority) {
			raftNode.setRole(NodeRole.LEADER);
			raftNode.setLeaderId(raftNode.getNodeId());
			System.out.println(
					raftNode.getNodeId()
							+ " ELECTED LEADER");
		}

	}

}
