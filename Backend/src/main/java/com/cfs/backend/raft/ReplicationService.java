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

		LogEntry existing = raftLog.getEntry(replicationRequest.getEntry().getIndex());

		if (existing != null && existing.getTerm() != replicationRequest.getEntry().getTerm()) {
			raftLog.truncateFrom(replicationRequest.getEntry().getIndex());
			existing = null;
		}
		if (existing == null) {raftLog.append(replicationRequest.getEntry());}

		return new ReplicationResponse(true);

	}
}
