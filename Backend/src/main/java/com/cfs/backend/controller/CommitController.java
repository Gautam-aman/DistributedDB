package com.cfs.backend.controller;

import com.cfs.backend.raft.CommitRequest;
import com.cfs.backend.raft.CommitResponse;
import com.cfs.backend.raft.CommitService;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/raft")
@RequiredArgsConstructor
public class CommitController {
	private final CommitService commitService;

	public CommitResponse commit(@RequestBody CommitRequest commitRequest) {
		return commitService.commit(commitRequest);
	}

}
