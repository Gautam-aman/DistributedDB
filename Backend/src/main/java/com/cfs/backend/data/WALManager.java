package com.cfs.backend.data;

import java.io.BufferedWriter;
import java.io.FileWriter;

import com.cfs.backend.model.LogEntry;

import org.springframework.stereotype.Component;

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

}
