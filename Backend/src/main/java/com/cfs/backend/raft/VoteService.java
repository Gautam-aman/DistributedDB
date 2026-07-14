package com.cfs.backend.raft;

import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class VoteService {

	private final RaftNode raftNode;

	public synchronized VoteResponse handleVoteRequest(VoteRequest request) {
		if (request.getTerm() < raftNode.getCurrentTerm()){
			return VoteResponse.builder()
					.term(raftNode.getCurrentTerm())
					.voteGranted(false)
					.build();
		}
		if (request.getTerm() > raftNode.getCurrentTerm()){
			raftNode.setCurrentTerm(request.getTerm());
			raftNode.setRole(NodeRole.FOLLOWER);
			raftNode.setVotedFor(null);
		}

		boolean canVote = raftNode.getVotedFor() == null || raftNode.getVotedFor().equals(request.getCandidateId());
		if (canVote){
			raftNode.setVotedFor(request.getCandidateId());
			return VoteResponse.builder()
					.term(raftNode.getCurrentTerm())
					.voteGranted(true)
					.build();
		}
		return VoteResponse.builder()
				.term(request.getTerm())
				.voteGranted(false)
				.build();

	}
}
