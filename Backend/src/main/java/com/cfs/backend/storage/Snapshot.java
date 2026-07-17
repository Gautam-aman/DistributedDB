package com.cfs.backend.storage;

import java.io.Serializable;
import java.util.Map;

public class Snapshot implements Serializable {
	private long lastIncludedIndex;
	private long lastIncludedTerm;
	private Map<String , String> data;
}
