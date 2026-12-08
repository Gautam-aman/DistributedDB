package com.cfs.backend.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Runs a real 3-node Raft cluster in one JVM over an in-memory network. */
class RaftClusterTest {

	private static final List<String> IDS = List.of("n1", "n2", "n3");
	private static final Duration WRITE_TIMEOUT = Duration.ofSeconds(2);

	private Path baseDir;
	private InMemoryNetwork network;
	private final List<RaftNode> nodes = new ArrayList<>();

	@BeforeEach
	void setUp() throws IOException {
		baseDir = Files.createTempDirectory("atlasdb-test");
	}

	@AfterEach
	void tearDown() throws IOException {
		nodes.forEach(RaftNode::close);
		try (Stream<Path> paths = Files.walk(baseDir)) {
			paths.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
		}
	}

	private void startCluster(int snapshotThreshold) {
		nodes.forEach(RaftNode::close);
		nodes.clear();
		network = new InMemoryNetwork();
		for (String id : IDS) {
			List<String> peers = IDS.stream().filter(p -> !p.equals(id)).toList();
			RaftSettings settings = new RaftSettings(id, peers, baseDir.resolve(id), Duration.ofMillis(150),
					Duration.ofMillis(300), Duration.ofMillis(30), snapshotThreshold, 50);
			RaftNode node = new RaftNode(settings, network.transportFor(id));
			network.register(id, node);
			nodes.add(node);
		}
		nodes.forEach(RaftNode::start);
	}

	private RaftNode node(String id) {
		return nodes.get(IDS.indexOf(id));
	}

	private RaftNode awaitLeader(String... excluding) {
		List<String> excluded = List.of(excluding);
		long deadline = System.currentTimeMillis() + 5000;
		while (System.currentTimeMillis() < deadline) {
			List<RaftNode> leaders = nodes.stream()
					.filter(n -> n.status().role() == Role.LEADER && !excluded.contains(n.status().nodeId()))
					.toList();
			if (leaders.size() == 1) {
				return leaders.get(0);
			}
			sleep(20);
		}
		throw new AssertionError("No single leader elected");
	}

	private static void awaitTrue(String what, BooleanSupplier condition) {
		long deadline = System.currentTimeMillis() + 5000;
		while (System.currentTimeMillis() < deadline) {
			if (condition.getAsBoolean()) {
				return;
			}
			sleep(20);
		}
		throw new AssertionError("Timed out waiting for: " + what);
	}

	private static void sleep(long millis) {
		try {
			Thread.sleep(millis);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	@Test
	void electsExactlyOneLeaderPerTerm() {
		startCluster(1000);
		RaftNode leader = awaitLeader();
		long term = leader.status().currentTerm();
		sleep(500);
		long leadersInTerm = nodes.stream()
				.filter(n -> n.status().role() == Role.LEADER && n.status().currentTerm() == term)
				.count();
		assertEquals(1, leadersInTerm);
		for (RaftNode n : nodes) {
			assertEquals(leader.status().nodeId(), n.status().leaderId());
		}
	}

	@Test
	void replicatesWritesToEveryNode() throws TimeoutException {
		startCluster(1000);
		RaftNode leader = awaitLeader();
		leader.submit(Command.put("user", "aman"), WRITE_TIMEOUT);
		leader.submit(Command.put("city", "delhi"), WRITE_TIMEOUT);
		leader.submit(Command.delete("city"), WRITE_TIMEOUT);

		assertEquals("aman", leader.read("user"));
		for (RaftNode n : nodes) {
			// All three writes are committed; wait until this node has applied them.
			awaitTrue("replication to " + n.status().nodeId(),
					() -> "aman".equals(n.localValue("user")) && n.localValue("city") == null);
		}
	}

	@Test
	void followersRedirectWrites() {
		startCluster(1000);
		RaftNode leader = awaitLeader();
		RaftNode follower = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
		awaitTrue("follower learns leader", () -> leader.status().nodeId().equals(follower.status().leaderId()));
		NotLeaderException e = assertThrows(NotLeaderException.class,
				() -> follower.submit(Command.put("k", "v"), WRITE_TIMEOUT));
		assertEquals(leader.status().nodeId(), e.leaderId());
	}

	@Test
	void committedWritesSurviveLeaderFailure() throws TimeoutException {
		startCluster(1000);
		RaftNode oldLeader = awaitLeader();
		String oldId = oldLeader.status().nodeId();
		long oldTerm = oldLeader.status().currentTerm();
		oldLeader.submit(Command.put("user", "aman"), WRITE_TIMEOUT);

		// Cut the leader off. Its next write cannot reach a majority and must not commit.
		network.isolate(oldId);
		assertThrows(TimeoutException.class,
				() -> oldLeader.submit(Command.put("ghost", "lost"), Duration.ofMillis(500)));

		RaftNode newLeader = awaitLeader(oldId);
		assertTrue(newLeader.status().currentTerm() > oldTerm);
		awaitTrue("new leader commits a no-op", () -> {
			try {
				return "aman".equals(newLeader.read("user"));
			} catch (NotLeaderException e) {
				return false;
			}
		});
		newLeader.submit(Command.put("country", "india"), WRITE_TIMEOUT);

		// Heal: the old leader steps down and its uncommitted entry is overwritten.
		network.heal(oldId);
		awaitTrue("old leader steps down and catches up",
				() -> oldLeader.status().role() == Role.FOLLOWER && "india".equals(oldLeader.localValue("country")));
		for (RaftNode n : nodes) {
			awaitTrue("consistent " + n.status().nodeId(), () -> "india".equals(n.localValue("country")));
			assertNull(n.localValue("ghost"));
			assertEquals("aman", n.localValue("user"));
		}
	}

	@Test
	void staleCandidateCannotWinElection() {
		startCluster(1000);
		RaftNode leader = awaitLeader();
		RaftNode voter = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
		// Wait until the voter holds the leader's first entry (its no-op); with an empty
		// log, granting the vote would be correct.
		awaitTrue("voter has the leader's entries", () -> voter.status().lastLogIndex() >= 1);
		long term = voter.status().currentTerm();
		// A candidate with an empty log asks for a vote in a higher term.
		Messages.RequestVoteResponse response = voter.handleRequestVote(
				new Messages.RequestVoteRequest(term + 5, "intruder", 0, 0));
		assertTrue(!response.voteGranted(), "vote must be refused to a candidate with a stale log");
	}

	@Test
	void restartedClusterRecoversFromDisk() throws TimeoutException {
		startCluster(1000);
		RaftNode leader = awaitLeader();
		for (int i = 0; i < 10; i++) {
			leader.submit(Command.put("key" + i, "value" + i), WRITE_TIMEOUT);
		}
		long term = leader.status().currentTerm();

		startCluster(1000); // closes every node and starts new ones on the same data directories
		RaftNode newLeader = awaitLeader();
		assertTrue(newLeader.status().currentTerm() > term, "term must be persisted across restarts");
		awaitTrue("data replayed from the persisted log", () -> {
			try {
				return "value9".equals(newLeader.read("key9"));
			} catch (NotLeaderException e) {
				return false;
			}
		});
		assertEquals("value0", newLeader.read("key0"));
	}

	@Test
	void laggingFollowerCatchesUpFromSnapshot() throws TimeoutException {
		startCluster(5);
		RaftNode leader = awaitLeader();
		RaftNode follower = nodes.stream().filter(n -> n != leader).findFirst().orElseThrow();
		network.isolate(follower.status().nodeId());

		for (int i = 0; i < 30; i++) {
			leader.submit(Command.put("key" + i, "value" + i), WRITE_TIMEOUT);
		}
		assertTrue(leader.status().snapshotIndex() > 0, "leader should have compacted its log");

		network.heal(follower.status().nodeId());
		awaitTrue("follower installs snapshot and catches up", () -> "value29".equals(follower.localValue("key29")));
		assertEquals("value0", follower.localValue("key0"));
		assertTrue(follower.status().snapshotIndex() > 0);
	}
}
