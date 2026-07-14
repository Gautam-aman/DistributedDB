package com.cfs.backend.controller;

import com.cfs.backend.Heartbeat.HeartbeatService;
import com.cfs.backend.raft.AppendEntriesRequest;
import com.cfs.backend.raft.AppendEntriesResponse;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/raft")
@RequiredArgsConstructor
public class HeartbeatController {
	private final HeartbeatService heartbeatService;

	public AppendEntriesResponse hearBeat(@RequestBody AppendEntriesRequest appendEntriesRequest) {
		return heartbeatService.handleHeartbeat(appendEntriesRequest);
	}

}
