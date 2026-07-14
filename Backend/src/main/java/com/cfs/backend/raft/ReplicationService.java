package com.cfs.backend.raft;


import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ReplicationService {

	private final RaftLog raftLog;

	public synchronized ReplicationResponse replicate(ReplicationRequest replicationRequest) {
		raftLog.append(replicationRequest.getEntry());
		return new ReplicationResponse(true);

	}
}
