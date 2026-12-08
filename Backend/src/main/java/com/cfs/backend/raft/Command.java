package com.cfs.backend.raft;

/**
 * A client command stored in the Raft log and applied to the state machine.
 * NOOP is appended by every new leader so it can commit entries from earlier terms.
 */
public record Command(Op op, String key, String value) {

	public enum Op { PUT, DELETE, NOOP }

	public static Command put(String key, String value) {
		return new Command(Op.PUT, key, value);
	}

	public static Command delete(String key) {
		return new Command(Op.DELETE, key, null);
	}

	public static Command noop() {
		return new Command(Op.NOOP, null, null);
	}
}
