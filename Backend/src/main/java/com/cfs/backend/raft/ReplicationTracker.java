package com.cfs.backend.raft;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

@Component
public class ReplicationTracker {

	private final Map<String , Long> nextIndex = new ConcurrentHashMap<>();

	public Long getNextIndex(String index){
		return nextIndex.get(index);
	}

	public void setNextIndex(String index, Long nextIndex){
		this.nextIndex.put(index, nextIndex);
	}

}
