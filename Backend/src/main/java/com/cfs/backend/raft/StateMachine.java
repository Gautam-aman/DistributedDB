package com.cfs.backend.raft;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** The replicated key-value map. Only committed log entries are applied to it, in index order. */
public class StateMachine {

	private final Map<String, String> data = new ConcurrentHashMap<>();

	public void apply(Command command) {
		switch (command.op()) {
			case PUT -> data.put(command.key(), command.value());
			case DELETE -> data.remove(command.key());
			case NOOP -> {
			}
		}
	}

	public String get(String key) {
		return data.get(key);
	}

	public int size() {
		return data.size();
	}

	public Map<String, String> copy() {
		return new HashMap<>(data);
	}

	public void restore(Map<String, String> snapshot) {
		data.clear();
		data.putAll(snapshot);
	}
}
