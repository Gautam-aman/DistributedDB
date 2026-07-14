package com.cfs.backend.service;

import com.cfs.backend.data.WALManager;
import com.cfs.backend.model.LogEntry;
import com.cfs.backend.storage.StateMachine;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class DatabaseService {

	private final StateMachine stateMachine;
	private final WALManager walManager;

	public void put(String key , String value) {

		LogEntry logEntry = LogEntry.builder()
				.operation("PUT")
				.key(key)
				.value(value)
				.build();

		walManager.append(logEntry);
		stateMachine.put(key,value);
	}

	public String get(String key) {
		return stateMachine.get(key);
	}

	public void delete(String key) {
		LogEntry logEntry = LogEntry
				.builder()
				.operation("DELETE")
				.key(key)
				.value(null)
				.build();
		walManager.append(logEntry);
		stateMachine.delete(key);
	}

}
