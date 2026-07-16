package com.cfs.backend.raft;

import java.util.List;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.storage.StateMachine;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;

import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
@RequiredArgsConstructor
public class FollowerRecoveryService{

	private final RaftNode raftNode;
	private final ClusterConfig clusterConfig;
	private final RestTemplate restTemplate;
	private final RaftLog raftLog;
	private final StateMachine stateMachine;

	@PostConstruct
	public void recover(){
		syncFromLeader();
	}

	private void syncFromLeader() {
		for(String peers : clusterConfig.getPeers()){
			try{
				List<LogEntry> logs = restTemplate.exchange(
						peers + "/raft/logs", HttpMethod.GET,
						null,
						new ParameterizedTypeReference<List<LogEntry>>() {
						}).getBody();
				if (logs == null) {
					continue;
				}
				recoverLogs(logs);
				break;
			}catch (Exception ignored){}
		}
	}

	private void recoverLogs(List<LogEntry> logs) {

		long localLastIndex = raftLog.getLastIndex();
		for(LogEntry entry : logs){
			if(entry.getIndex() <= localLastIndex){
				continue;
			}
			raftLog.append(entry);
			stateMachine.apply(entry.getOperation(),entry.getKey(),entry.getValue());
			raftNode.setCommitIndex(entry.getIndex());
		}

		System.out.println(raftNode.getNodeId() + " synced " + logs.size() + " logs");
	}



}
