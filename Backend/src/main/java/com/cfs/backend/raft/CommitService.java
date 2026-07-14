package com.cfs.backend.raft;

import com.cfs.backend.model.LogEntry;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class CommitService {

	private final RaftNode raftNode;
	private final RaftLog raftLog;
	private final StateMachineApplier stateMachineApplier;

	public synchronized CommitResponse commit(CommitRequest commitRequest){
		long target = commitRequest.getCommitIndex();
		while(raftNode.getCommitIndex() < target){
			long next = raftNode.getCommitIndex() + 1;
			LogEntry entry  =raftLog.get(next);
			stateMachineApplier.apply(entry);
			raftNode.setCommitIndex(next);
		}
		return new CommitResponse(true);
	}
}
