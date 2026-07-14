package com.cfs.backend.controller;

import com.cfs.backend.raft.VoteRequest;
import com.cfs.backend.raft.VoteResponse;
import com.cfs.backend.raft.VoteService;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/raft")
@RequiredArgsConstructor
public class VoteController {

	private final VoteService voteService;

	public VoteResponse requestVote(@RequestBody VoteRequest voteRequest) {
		return voteService.handleVoteRequest(voteRequest);
	}

}
