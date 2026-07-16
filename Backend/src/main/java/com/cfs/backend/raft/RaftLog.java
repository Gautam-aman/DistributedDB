package com.cfs.backend.raft;

import java.util.ArrayList;
import java.util.List;

import com.cfs.backend.model.LogEntry;
import lombok.Data;

import org.springframework.stereotype.Component;

@Component
@Data
public class RaftLog {
	private final List<LogEntry> entries = new ArrayList<>();

	public synchronized void append(LogEntry entry) {
		entries.add(entry);
	}

	public synchronized long getLastIndex(){
		return entries.size();
	}

	public synchronized LogEntry get(long index){
		return entries.get((int)index-1);
	}

	public synchronized int size() {return entries.size();}

	public synchronized List<LogEntry> getEntriesAfter(long index) {
		return entries.stream()
				.filter(e ->
						e.getIndex() > index)
				.toList();
	}


}
