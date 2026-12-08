package com.cfs.backend.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class RaftLogTest {

	@Test
	void indexesStartAtOneAndTrackTerms() {
		RaftLog log = new RaftLog();
		assertEquals(0, log.lastIndex());
		assertEquals(0, log.lastTerm());
		log.append(1, Command.put("a", "1"));
		log.append(1, Command.put("b", "2"));
		log.append(2, Command.put("c", "3"));
		assertEquals(3, log.lastIndex());
		assertEquals(2, log.lastTerm());
		assertEquals(1, log.termAt(2));
		assertEquals(-1, log.termAt(4));
		assertEquals("b", log.entry(2).command().key());
	}

	@Test
	void truncateRemovesSuffix() {
		RaftLog log = new RaftLog();
		for (int i = 0; i < 5; i++) {
			log.append(1, Command.put("k" + i, "v"));
		}
		log.truncateFrom(3);
		assertEquals(2, log.lastIndex());
		log.append(new LogEntry(3, 2, Command.put("x", "y")));
		assertEquals(2, log.termAt(3));
	}

	@Test
	void compactionKeepsIndexesStable() {
		RaftLog log = new RaftLog();
		for (int i = 1; i <= 10; i++) {
			log.append(i <= 6 ? 1 : 2, Command.put("k" + i, "v" + i));
		}
		log.compactUpTo(6, 1);
		assertEquals(6, log.snapshotIndex());
		assertEquals(10, log.lastIndex());
		assertEquals(1, log.termAt(6));
		assertEquals(-1, log.termAt(5));
		assertEquals("k7", log.entry(7).command().key());
		assertEquals(List.of(8L, 9L), log.entriesFrom(8, 2).stream().map(LogEntry::index).toList());
		assertThrows(IndexOutOfBoundsException.class, () -> log.entry(6));
		assertEquals(7, log.firstIndexOfTerm(9));
	}

	@Test
	void durableStoreRoundTrips() throws IOException {
		Path dir = Files.createTempDirectory("atlasdb-store");
		DurableStore store = new DurableStore(dir);
		store.saveMeta(7, "http://localhost:8082");
		store.appendEntries(List.of(new LogEntry(1, 1, Command.put("tab\tkey", "line\nvalue")),
				new LogEntry(2, 1, Command.delete("gone"))));
		store.appendEntries(List.of(new LogEntry(3, 2, Command.noop())));
		store.saveSnapshot(2, 1, Map.of("k", "v"));

		DurableStore reopened = new DurableStore(dir);
		assertEquals(new DurableStore.Meta(7, "http://localhost:8082"), reopened.loadMeta());
		List<LogEntry> entries = reopened.loadLog();
		assertEquals(3, entries.size());
		assertEquals("tab\tkey", entries.get(0).command().key());
		assertEquals("line\nvalue", entries.get(0).command().value());
		assertNull(entries.get(1).command().value());
		assertEquals(Command.Op.NOOP, entries.get(2).command().op());
		assertEquals(Map.of("k", "v"), reopened.loadSnapshot().data());

		reopened.saveMeta(8, null);
		assertNull(new DurableStore(dir).loadMeta().votedFor());
	}
}
