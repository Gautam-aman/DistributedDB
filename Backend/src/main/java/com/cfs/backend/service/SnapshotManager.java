package com.cfs.backend.service;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.HashMap;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.raft.RaftLog;
import com.cfs.backend.storage.Snapshot;
import com.cfs.backend.storage.StateMachine;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class SnapshotManager {

	private static final int SNAPSHOT_THRESHOLD = 100;
	private static final String SNAPSHOT_FILE = "data/snapshot.bin";
	private final StateMachine stateMachine;
	private final RaftLog raftLog;

	public synchronized void createSnapshot() {
		try{
			long lastIndex = raftLog.getLastIndex();
			LogEntry entry = raftLog.getEntry(lastIndex);
			Snapshot snapshot = new Snapshot(lastIndex ,
					entry == null ? 0 : entry.getTerm(),
					new HashMap<>(stateMachine.getStore())
			);
			try(ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(SNAPSHOT_FILE))) {
				oos.writeObject(snapshot);
			}
			raftLog.compact(lastIndex);
		}
		catch (Exception e){
			throw new RuntimeException(e);
		}
	}

	public Snapshot loadSnapshot() {

		File file = new File(SNAPSHOT_FILE);
		if (!file.exists()) {
			return null;
		}
		try (ObjectInputStream in = new ObjectInputStream(new FileInputStream(file))) {
			return (Snapshot) in.readObject();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	public void restoreSnapshot() {
		Snapshot snapshot = loadSnapshot();
		if (snapshot == null) {
			return;
		}
		stateMachine.getStore().clear();
		stateMachine.getStore().putAll(snapshot.getData());
		System.out.println(
				"Recovered snapshot up to index "
						+ snapshot.getLastIncludedIndex());
	}

}
