package com.cfs.backend.raft;

import java.util.List;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.service.SnapshotManager;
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
	private final SnapshotManager snapshotManager;

	@PostConstruct
	public void recover(){
		snapshotManager.restoreSnapshot();
		syncFromLeader();
	}

	private void syncFromLeader() {
		long localIndex = raftLog.getLastIndex();
		for (String peer : clusterConfig.getPeers()) {
			try {
				SyncResponse response = restTemplate.postForObject(peer + "/raft/sync",
								new SyncRequest(localIndex),
								SyncResponse.class);
				if (response == null) {
					continue;
				}
				recoverLogs(response.getEntries());
				break;
			} catch (Exception ignored) {}
		}
	}

	private void recoverLogs(
			List<LogEntry> logs) {
		for (LogEntry entry : logs) {
			raftLog.append(entry);
			stateMachine.apply(entry.getOperation(), entry.getKey(),  entry.getValue());
			raftNode.setCommitIndex(
					entry.getIndex());}
		System.out.println(raftNode.getNodeId() + " recovered " + logs.size() + " entries");
	}
}
