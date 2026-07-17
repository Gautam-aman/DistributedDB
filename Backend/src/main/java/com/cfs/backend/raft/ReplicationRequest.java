package com.cfs.backend.raft;

import com.cfs.backend.model.LogEntry;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ReplicationRequest {
	private LogEntry entry;
	private long prevLogIndex;
	private long prevLogTerm;

	public ReplicationRequest(LogEntry entry) {
	}

	public ReplicationRequest(long l, long prevLogIndex, LogEntry entry) {
	}
}
