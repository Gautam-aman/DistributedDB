package com.cfs.backend.controller;

import com.cfs.backend.raft.ReplicationRequest;
import com.cfs.backend.raft.ReplicationResponse;
import com.cfs.backend.raft.ReplicationService;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;

@Controller
@RequestMapping("/raft")
@RequiredArgsConstructor
public class ReplicationController {

	private final ReplicationService replicationService;

	@PostMapping("/replicate")
	public ReplicationResponse replicate(@RequestBody ReplicationRequest replicationRequest) {
		return replicationService.replicate(replicationRequest);
	}

}
