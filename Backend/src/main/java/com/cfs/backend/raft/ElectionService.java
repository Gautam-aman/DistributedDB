package com.cfs.backend.raft;


import java.sql.Time;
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
	private final ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor();
	private final ReplicationTracker tracker;
	private final RaftLog raftLog;
	


	@PostConstruct
	public void startElectionTimer() {
		if (raftNode.isElectionInProgress()) {
			return;
		}
		raftNode.setElectionInProgress(true);
		scheduleElectionTimeout();
	}

	private void scheduleElectionTimeout() {
		long timeout = generateElectionTimeout();
		scheduler.schedule(this::onElectionTimeout , timeout , TimeUnit.MILLISECONDS);
		System.out.println(raftNode.getNodeId() + "timeout = " + timeout + "ms");
	}

	private long generateElectionTimeout() {
		return 150 + random.nextInt(150);
	}

	private void onElectionTimeout() {

		long now = System.currentTimeMillis();
		long elapsed = now - raftNode.getLastHeartbeatTime();
		if (raftNode.getRole() == NodeRole.LEADER) {
			return;
		}
		if (elapsed >= 150){
			startElection();
		}

		scheduleElectionTimeout();

		/*if (raftNode.getRole() == NodeRole.LEADER) {
			return;
		}
		startElection();*/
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
			initializeFollowerIndexes();
			raftNode.setLeaderId(raftNode.getNodeId());
			startHeartbeat();
			System.out.println(
					raftNode.getNodeId()
							+ " ELECTED LEADER");
			raftNode.setElectionInProgress(false);
			return;
		}
		raftNode.setElectionInProgress(false);

	}

	private void initializeFollowerIndexes() {
		long next = raftLog.getLastIndex() + 1;
		for (String peer : clusterConfig.getPeers()) {
			tracker.setNextIndex(
					peer,
					next
			);
		}
	}

	private void startHeartbeat() {
		heartbeatScheduler.scheduleAtFixedRate(
				this::sendHeartbeats,
				0,
				100,
				TimeUnit.MILLISECONDS
		);
	}

	private void sendHeartbeats() {
		if (raftNode.getRole() != NodeRole.LEADER) {
			return;
		}

		for(String peerPerson : clusterConfig.getPeers()) {
			try{
				AppendEntriesRequest request = new AppendEntriesRequest(
						(raftNode.getCurrentTerm()),
						raftNode.getNodeId()
				);
				restTemplate.postForObject(
						peerPerson +
								"/raft/append-entries",
						request,
						AppendEntriesResponse.class
				);
			}
			catch (Exception ignored){}
		}

	}

}
