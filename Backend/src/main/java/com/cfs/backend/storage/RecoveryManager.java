package com.cfs.backend.storage;

import java.util.List;

import com.cfs.backend.data.WALManager;
import com.cfs.backend.model.LogEntry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class RecoveryManager {

	private final WALManager walManager;
	private final StateMachine stateMachine;

	@PostConstruct
	public void recover(){

		List<LogEntry> logs = walManager.readLogs();
		for(LogEntry log : logs){
			stateMachine.apply(log.getOperation() , log.getKey(),  log.getValue());
		}

		System.out.println("Recovery completed of" + logs.size() + " logs");

	}

}
