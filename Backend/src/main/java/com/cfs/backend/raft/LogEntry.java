package com.cfs.backend.raft;

/** One entry of the replicated log. Indexes start at 1. */
public record LogEntry(long index, long term, Command command) {
}
