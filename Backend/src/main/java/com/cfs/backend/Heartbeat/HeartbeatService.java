package com.cfs.backend.Heartbeat;

import com.cfs.backend.raft.AppendEntriesRequest;
import com.cfs.backend.raft.AppendEntriesResponse;
import com.cfs.backend.raft.NodeRole;
import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.VoteRequest;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.RequestBody;

@Service
@RequiredArgsConstructor
public class HeartbeatService {
	private final RaftNode raftNode;

	public synchronized AppendEntriesResponse handleHeartbeat(AppendEntriesRequest request) {
		if (request.getTerm() < raftNode.getCurrentTerm()){
			return new AppendEntriesResponse(raftNode.getCurrentTerm(), false);
		}
		raftNode.setCurrentTerm(request.getTerm());
		raftNode.setLeaderId(request.getLeaderId());
		raftNode.setRole(NodeRole.FOLLOWER);
		raftNode.setLastHeartbeatTime(System.currentTimeMillis());
		return new AppendEntriesResponse(raftNode.getCurrentTerm(), true);
	}

}
