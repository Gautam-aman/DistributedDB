package com.cfs.backend.raft;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * In-memory view of the log after the latest snapshot.
 *
 * Entries up to {@code snapshotIndex} have been compacted into the snapshot, so the
 * entry with index i is stored at position {@code i - snapshotIndex - 1}. Not
 * thread-safe: {@link RaftNode} guards it with its own lock.
 */
public class RaftLog {

	private final List<LogEntry> entries = new ArrayList<>();
	private long snapshotIndex;
	private long snapshotTerm;

	public long snapshotIndex() {
		return snapshotIndex;
	}

	public long snapshotTerm() {
		return snapshotTerm;
	}

	public long lastIndex() {
		return snapshotIndex + entries.size();
	}

	public long lastTerm() {
		return entries.isEmpty() ? snapshotTerm : entries.get(entries.size() - 1).term();
	}

	/** Term of the entry at {@code index}, or -1 if it is not available (compacted or beyond the end). */
	public long termAt(long index) {
		if (index == snapshotIndex) {
			return snapshotTerm;
		}
		if (index < snapshotIndex || index > lastIndex()) {
			return -1;
		}
		return entries.get(position(index)).term();
	}

	public LogEntry entry(long index) {
		if (index <= snapshotIndex || index > lastIndex()) {
			throw new IndexOutOfBoundsException("No log entry " + index + " (snapshot " + snapshotIndex
					+ ", last " + lastIndex() + ")");
		}
		return entries.get(position(index));
	}

	/** Up to {@code max} entries starting at {@code from}. */
	public List<LogEntry> entriesFrom(long from, int max) {
		if (from > lastIndex()) {
			return List.of();
		}
		int start = position(Math.max(from, snapshotIndex + 1));
		int end = Math.min(entries.size(), start + max);
		return List.copyOf(entries.subList(start, end));
	}

	public List<LogEntry> all() {
		return Collections.unmodifiableList(entries);
	}

	public LogEntry append(long term, Command command) {
		LogEntry entry = new LogEntry(lastIndex() + 1, term, command);
		entries.add(entry);
		return entry;
	}

	/** Appends an entry received from the leader; its index must be exactly lastIndex() + 1. */
	public void append(LogEntry entry) {
		if (entry.index() != lastIndex() + 1) {
			throw new IllegalArgumentException("Expected index " + (lastIndex() + 1) + " but got " + entry.index());
		}
		entries.add(entry);
	}

	/** Deletes the entry at {@code index} and everything after it. */
	public void truncateFrom(long index) {
		if (index <= snapshotIndex) {
			throw new IllegalArgumentException("Cannot truncate committed snapshot entries at " + index);
		}
		if (index > lastIndex()) {
			return;
		}
		entries.subList(position(index), entries.size()).clear();
	}

	/** First index of the term that the entry at {@code index} belongs to (used for fast log repair). */
	public long firstIndexOfTerm(long index) {
		long term = termAt(index);
		long i = index;
		while (i - 1 > snapshotIndex && termAt(i - 1) == term) {
			i--;
		}
		return i;
	}

	/** Drops entries up to and including {@code index} after they were captured in a snapshot. */
	public void compactUpTo(long index, long term) {
		if (index <= snapshotIndex) {
			return;
		}
		if (index >= lastIndex()) {
			entries.clear();
		} else {
			entries.subList(0, position(index) + 1).clear();
		}
		snapshotIndex = index;
		snapshotTerm = term;
	}

	/** Replaces the whole log with a snapshot received from the leader. */
	public void resetToSnapshot(long index, long term) {
		entries.clear();
		snapshotIndex = index;
		snapshotTerm = term;
	}

	private int position(long index) {
		return (int) (index - snapshotIndex - 1);
	}
}
