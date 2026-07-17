package com.cfs.backend.storage;

import java.io.Serializable;
import java.util.Map;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Snapshot implements Serializable {
	private long lastIncludedIndex;
	private long lastIncludedTerm;
	private Map<String , String> data;

	public Snapshot(long lastIndex, long l) {
	}
}
