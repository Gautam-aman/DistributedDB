package com.cfs.backend.raft;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.storage.StateMachine;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class StateMachineApplier {

	private final StateMachine stateMachine;

	public void apply(LogEntry entry){
		switch (entry.getOperation()){
			case "PUT":
				stateMachine.put(
						entry.getKey(),
						entry.getValue());
				break;

			case "DELETE":
				stateMachine.delete(
						entry.getKey());
				break;
		}
	}

}
