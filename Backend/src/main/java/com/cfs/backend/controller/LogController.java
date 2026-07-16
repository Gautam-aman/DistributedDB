package com.cfs.backend.controller;

import java.util.List;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.raft.RaftLog;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/raft ")
@RequiredArgsConstructor
public class LogController {
	private final RaftLog raftLog;

	@GetMapping("/logs")
	public List<LogEntry> getlogs(){
		return raftLog.getEntries();
	}

}
