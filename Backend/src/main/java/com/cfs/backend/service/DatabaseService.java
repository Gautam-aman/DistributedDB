package com.cfs.backend.service;

import com.cfs.backend.data.WALManager;
import com.cfs.backend.model.LogEntry;
import com.cfs.backend.raft.LogReplicationService;
import com.cfs.backend.raft.NodeRole;
import com.cfs.backend.raft.RaftLog;
import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.ReplicationService;
import com.cfs.backend.raft.StateMachineApplier;
import com.cfs.backend.storage.StateMachine;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class DatabaseService {

	private final StateMachine stateMachine;
	private final WALManager walManager;
	private final RaftLog raftLog;
	private final LogReplicationService replicationService;
	private final RaftNode raftNode;
	private final StateMachineApplier stateMachineApplier;

	public void put(String key , String value) {

		if (raftNode.getRole() != NodeRole.LEADER) {
			throw new RuntimeException("Not a leader node");
		}

		LogEntry entry = LogEntry.builder()
				.term(raftNode.getCurrentTerm())
				.index(raftLog.getLastIndex())
				.operation("PUT")
				.key(key)
				.value(value)
				.build();

		raftLog.append(entry);

		boolean committed = replicationService.replicate(entry);
		if (!committed){
			throw new RuntimeException("Failed to replicate");
		}

		raftNode.setCommitIndex(entry.getIndex());
		stateMachineApplier.apply(entry);


	}

	public String get(String key) {
		return stateMachine.get(key);
	}

	public void delete(String key) {
		LogEntry logEntry = LogEntry
				.builder()
				.operation("DELETE")
				.key(key)
				.value(null)
				.build();
		walManager.append(logEntry);
		stateMachine.delete(key);
	}

}
