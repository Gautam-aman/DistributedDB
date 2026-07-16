package com.cfs.backend.controller;

import com.cfs.backend.raft.RaftLog;
import com.cfs.backend.raft.SyncRequest;
import com.cfs.backend.raft.SyncResponse;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/raft")
@RequiredArgsConstructor
public class SyncController {
	private final RaftLog raftLog;

	@PostMapping("/sync")
	public SyncResponse sync(@RequestBody SyncRequest syncRequest) {
		return  new SyncResponse(
				raftLog.getEntriesAfter(syncRequest.getLastIndex())
		);
	}

}
