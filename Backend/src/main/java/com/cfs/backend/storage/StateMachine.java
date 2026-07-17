package com.cfs.backend.storage;


import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.cfs.backend.raft.RaftLog;
import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.ReplicationService;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@Component
public class StateMachine {



	// Actual Db
	private final Map<String , String> store = new ConcurrentHashMap<>();

	public void put(String key , String value){
		store.put(key, value);
	}

	public String get(String key){
		return store.get(key);
	}

	public void delete(String key){
		store.remove(key);
	}

	public Map<String, String> getAll(){
		return store;
	}

	public void apply(String operation , String key , String value){
		switch (operation) {
			case "PUT":
				store.put(key, value);
				break;
			case "DELETE":
				store.remove(key);
				break;
		}
	}

	public Map<String , String> getStore(){
		return store;
	}

}
