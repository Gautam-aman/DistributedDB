package com.cfs.backend.raft;

/** Thrown when a client request reaches a node that is not the leader. */
public class NotLeaderException extends RuntimeException {

	private final String leaderId;

	public NotLeaderException(String leaderId) {
		super(leaderId == null ? "No leader elected yet" : "Not the leader; send requests to " + leaderId);
		this.leaderId = leaderId;
	}

	/** Address of the current leader if known, otherwise null. */
	public String leaderId() {
		return leaderId;
	}
}
