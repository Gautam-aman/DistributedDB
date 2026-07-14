package com.cfs.backend.data;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.util.ArrayList;
import java.util.List;

import com.cfs.backend.model.LogEntry;
import com.cfs.backend.raft.RaftLog;
import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.ReplicationService;
import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Component;

@RequiredArgsConstructor
@Component
public class WALManager {

	// WAL -> Write Ahead Log

	private static final String LOG_FILE = "data/node.log";


	public synchronized void append(LogEntry logEntry) {
		try(BufferedWriter writer = new BufferedWriter(new FileWriter(LOG_FILE, true))) {

			writer.write(
				logEntry.getOperation()
						+ ","
					+ logEntry.getKey()
					+ ","
					+ logEntry.getValue()
			);

			writer.newLine();

		}
		catch(Exception ex){
			throw new RuntimeException(ex);
		}
	}

	public List<LogEntry> readLogs() {
		List<LogEntry> logs = new ArrayList<>();
		File file = new File(LOG_FILE);

		if (!file.exists()) {
			return logs;
		}

		try(BufferedReader reader = new BufferedReader(new FileReader(file))) {
			String line;

			while ((line = reader.readLine()) != null) {
				String[] parts = line.split(",");
				String operation = parts[0];
				String key = parts[1];
				//String value = parts[2];

				String value = parts.length > 2 ? parts[2] : null;

				logs.add(new LogEntry(operation, key, value));

			}

		}
		catch(Exception ex){
			throw new RuntimeException(ex);
		}

		return logs;

	}

}
