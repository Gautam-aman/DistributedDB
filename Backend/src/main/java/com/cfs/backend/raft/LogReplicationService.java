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

	public boolean replicate(LogEntry entry) {
		int ack = 1;
		for(String peerPersons : clusterConfig.getPeers()) {
			try{

				ReplicationResponse response =
						restTemplate.postForObject(
								peerPersons +
										"/raft/replicate",
								new ReplicationRequest(
										entry),
								ReplicationResponse.class
						);

				if (response != null && 	response.isSuccess()) {
					ack++;
				}

			}
			catch(Exception ignored){}

		}
		int clusterSize = clusterConfig.getPeers().size()+1;
		int majority = clusterSize/2 +1 ;
		return ack >= majority;
	}

}
