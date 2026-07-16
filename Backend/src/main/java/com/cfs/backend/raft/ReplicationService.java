package com.cfs.backend.raft;


import com.cfs.backend.model.LogEntry;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ReplicationService {

	private final RaftLog raftLog;

	public synchronized ReplicationResponse replicate(ReplicationRequest replicationRequest) {
		LogEntry previous = raftLog.getEntry(replicationRequest.getPrevLogIndex());

		if (replicationRequest.getPrevLogIndex() > 0) {
			if (previous == null || previous.getTerm() != replicationRequest.getPrevLogTerm()) {
				return new ReplicationResponse(false);
			}
		}

		return new ReplicationResponse(true);

	}
}
