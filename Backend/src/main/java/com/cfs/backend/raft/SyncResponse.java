package com.cfs.backend.raft;

import java.util.List;

import com.cfs.backend.model.LogEntry;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class SyncResponse {
	private List<LogEntry> entries;

}
