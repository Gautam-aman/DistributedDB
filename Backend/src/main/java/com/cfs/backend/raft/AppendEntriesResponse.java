package com.cfs.backend.raft;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class AppendEntriesResponse {
	private long term;
	private boolean success;
}
