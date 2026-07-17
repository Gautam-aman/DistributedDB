package com.cfs.backend.raft;

import com.cfs.backend.model.LogEntry;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
@RequiredArgsConstructor
public class LogReplicationService {
	private final ClusterConfig	clusterConfig;
	private final RaftNode raftNode;
	private final RaftLog raftLog;
	private final RestTemplate restTemplate = new RestTemplate();
	private final ReplicationTracker tracker;

	public boolean replicate(LogEntry entry) {
		int ack = 1;
		for(String peerPersons : clusterConfig.getPeers()) {
			try{

				ReplicationResponse response =
						restTemplate.postForObject(
								peerPersons +
										"/raft/replicate",
								new ReplicationRequest(entry),
								ReplicationResponse.class
						);

				boolean success = replicateToFollower(peerPersons, entry);

				if (response != null && 	response.isSuccess() && success) {
					ack++;
				}

			}
			catch(Exception ignored){}

		}
		int clusterSize = clusterConfig.getPeers().size()+1;
		int majority = clusterSize/2 +1 ;
		return ack >= majority;
	}

	private boolean replicateToFollower(
			String follower,
			LogEntry entry) {

		long nextIndex =
				tracker.getNextIndex(
						follower);

		while (nextIndex > 0) {

			try {

				LogEntry previous =
						raftLog.getEntry(
								nextIndex - 1);

				ReplicationRequest request =
						new ReplicationRequest(

								previous == null
										? 0
										: previous.getIndex(),

								previous == null
										? 0
										: previous.getTerm(),

								entry
						);

				ReplicationResponse response =
						restTemplate.postForObject(

								follower +
										"/raft/replicate",

								request,

								ReplicationResponse.class
						);

				if (response != null &&
						response.isSuccess()) {

					tracker.setNextIndex(
							follower,
							entry.getIndex() + 1);

					return true;
				}

				nextIndex--;

				tracker.setNextIndex(
						follower,
						nextIndex);

			} catch (Exception e) {

				return false;
			}
		}

		return false;
	}
}
