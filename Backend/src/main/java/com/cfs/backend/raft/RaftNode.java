package com.cfs.backend.raft;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.cfs.backend.raft.Messages.AppendEntriesRequest;
import com.cfs.backend.raft.Messages.AppendEntriesResponse;
import com.cfs.backend.raft.Messages.InstallSnapshotRequest;
import com.cfs.backend.raft.Messages.InstallSnapshotResponse;
import com.cfs.backend.raft.Messages.RequestVoteRequest;
import com.cfs.backend.raft.Messages.RequestVoteResponse;

/**
 * One Raft server: leader election, log replication, commitment, snapshots and
 * persistence, following Figure 2 of the Raft paper.
 *
 * All state is guarded by this object's monitor. Network calls never happen while
 * holding the lock: requests are built under the lock, sent asynchronously, and
 * responses re-enter the lock and are discarded if the term or role changed in
 * the meantime.
 */
public class RaftNode implements AutoCloseable {

	private static final Logger log = Logger.getLogger(RaftNode.class.getName());
	private static final long TICK_MILLIS = 10;

	private final RaftSettings settings;
	private final Transport transport;
	private final DurableStore store;
	private final StateMachine stateMachine = new StateMachine();
	private final RaftLog raftLog = new RaftLog();
	private final ScheduledExecutorService ticker;

	// Persistent state (written to disk before answering any RPC)
	private long currentTerm;
	private String votedFor;

	// Volatile state
	private Role role = Role.FOLLOWER;
	private String leaderId;
	private long commitIndex;
	private long lastApplied;
	private long electionDeadline;
	private long lastHeartbeatSent;

	// Candidate state
	private final Set<String> votesReceived = new HashSet<>();

	// Leader state, reinitialized after each election
	private final Map<String, Long> nextIndex = new HashMap<>();
	private final Map<String, Long> matchIndex = new HashMap<>();
	private final Set<String> inFlight = new HashSet<>();

	// Client writes waiting for their entry to be applied: log index -> (term, future)
	private final TreeMap<Long, Pending> pending = new TreeMap<>();

	private record Pending(long term, CompletableFuture<Void> future) {
	}

	public RaftNode(RaftSettings settings, Transport transport) {
		this.settings = settings;
		this.transport = transport;
		this.store = new DurableStore(settings.dataDir());
		this.ticker = Executors.newSingleThreadScheduledExecutor(r -> {
			Thread t = new Thread(r, "raft-ticker-" + settings.nodeId());
			t.setDaemon(true);
			return t;
		});
		recover();
	}

	/** Starts the election timer. Separate from the constructor so tests can wire nodes first. */
	public void start() {
		synchronized (this) {
			resetElectionDeadline();
		}
		ticker.scheduleWithFixedDelay(this::tick, TICK_MILLIS, TICK_MILLIS, TimeUnit.MILLISECONDS);
	}

	@Override
	public void close() {
		ticker.shutdownNow();
		synchronized (this) {
			failPending(new NotLeaderException(null));
		}
	}

	// ------------------------------------------------------------------ recovery

	private synchronized void recover() {
		DurableStore.Meta meta = store.loadMeta();
		currentTerm = meta.currentTerm();
		votedFor = meta.votedFor();

		DurableStore.SnapshotData snapshot = store.loadSnapshot();
		if (snapshot != null) {
			stateMachine.restore(snapshot.data());
			raftLog.resetToSnapshot(snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm());
			commitIndex = snapshot.lastIncludedIndex();
			lastApplied = snapshot.lastIncludedIndex();
		}
		for (LogEntry entry : store.loadLog()) {
			// Entries already covered by the snapshot can remain if we crashed
			// between saving the snapshot and rewriting the log file.
			if (entry.index() > raftLog.lastIndex()) {
				raftLog.append(entry);
			}
		}
		// commitIndex is volatile: entries after the snapshot are re-committed once a
		// leader confirms them, then applied again from the snapshot state.
		log.info(() -> settings.nodeId() + " recovered: term=" + currentTerm + " votedFor=" + votedFor
				+ " snapshot=" + raftLog.snapshotIndex() + " lastLogIndex=" + raftLog.lastIndex());
	}

	// ------------------------------------------------------------------ timers

	private void tick() {
		try {
			boolean startElection = false;
			boolean sendHeartbeats = false;
			synchronized (this) {
				long now = System.nanoTime();
				if (role == Role.LEADER) {
					sendHeartbeats = now - lastHeartbeatSent >= settings.heartbeatInterval().toNanos();
				} else if (now >= electionDeadline) {
					startElection = true;
				}
			}
			if (startElection) {
				startElection();
			}
			if (sendHeartbeats) {
				replicateToAll();
			}
		} catch (RuntimeException e) {
			log.log(Level.WARNING, settings.nodeId() + " tick failed", e);
		}
	}

	private void resetElectionDeadline() {
		long min = settings.electionTimeoutMin().toNanos();
		long max = settings.electionTimeoutMax().toNanos();
		electionDeadline = System.nanoTime() + ThreadLocalRandom.current().nextLong(min, max);
	}

	// ------------------------------------------------------------------ elections

	private void startElection() {
		RequestVoteRequest request;
		synchronized (this) {
			if (role == Role.LEADER) {
				return;
			}
			role = Role.CANDIDATE;
			currentTerm++;
			votedFor = settings.nodeId();
			leaderId = null;
			persistMeta();
			votesReceived.clear();
			votesReceived.add(settings.nodeId());
			resetElectionDeadline();
			log.info(() -> settings.nodeId() + " starts election for term " + currentTerm);
			if (votesReceived.size() >= settings.majority()) {
				becomeLeader(); // single-node cluster
				return;
			}
			request = new RequestVoteRequest(currentTerm, settings.nodeId(), raftLog.lastIndex(), raftLog.lastTerm());
		}
		for (String peer : settings.peers()) {
			transport.requestVote(peer, request)
					.whenComplete((response, error) -> {
						if (response != null) {
							onVoteResponse(peer, request.term(), response);
						}
					});
		}
	}

	private synchronized void onVoteResponse(String peer, long electionTerm, RequestVoteResponse response) {
		if (response.term() > currentTerm) {
			stepDown(response.term());
			return;
		}
		if (role != Role.CANDIDATE || currentTerm != electionTerm || !response.voteGranted()) {
			return;
		}
		votesReceived.add(peer);
		if (votesReceived.size() >= settings.majority()) {
			becomeLeader();
		}
	}

	private void becomeLeader() {
		role = Role.LEADER;
		leaderId = settings.nodeId();
		nextIndex.clear();
		matchIndex.clear();
		inFlight.clear();
		for (String peer : settings.peers()) {
			nextIndex.put(peer, raftLog.lastIndex() + 1);
			matchIndex.put(peer, 0L);
		}
		// A no-op from the new term lets the leader commit entries left over from
		// earlier terms (they may only be committed indirectly; Raft paper, 5.4.2).
		appendLocally(Command.noop());
		log.info(() -> settings.nodeId() + " became leader for term " + currentTerm);
		lastHeartbeatSent = 0; // replicate on the next tick
		advanceCommitIndex();
	}

	/** Adopts a newer term (or yields to a leader of the same term) and becomes a follower. */
	private void stepDown(long term) {
		if (term > currentTerm) {
			currentTerm = term;
			votedFor = null;
			persistMeta();
		}
		if (role == Role.LEADER) {
			failPending(new NotLeaderException(null));
		}
		role = Role.FOLLOWER;
		resetElectionDeadline();
	}

	public synchronized RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
		if (request.term() < currentTerm) {
			return new RequestVoteResponse(currentTerm, false);
		}
		if (request.term() > currentTerm) {
			stepDown(request.term());
			leaderId = null;
		}
		// Election restriction (Raft paper, 5.4.1): only vote for a candidate whose log
		// is at least as up to date as ours, so every new leader has all committed entries.
		boolean logOk = request.lastLogTerm() > raftLog.lastTerm()
				|| (request.lastLogTerm() == raftLog.lastTerm() && request.lastLogIndex() >= raftLog.lastIndex());
		boolean canVote = votedFor == null || votedFor.equals(request.candidateId());
		if (logOk && canVote) {
			votedFor = request.candidateId();
			persistMeta();
			resetElectionDeadline();
			return new RequestVoteResponse(currentTerm, true);
		}
		return new RequestVoteResponse(currentTerm, false);
	}

	// ------------------------------------------------------------------ replication (leader)

	private void replicateToAll() {
		synchronized (this) {
			if (role != Role.LEADER) {
				return;
			}
			lastHeartbeatSent = System.nanoTime();
		}
		for (String peer : settings.peers()) {
			replicateTo(peer);
		}
	}

	private void replicateTo(String peer) {
		AppendEntriesRequest appendRequest = null;
		InstallSnapshotRequest snapshotRequest = null;
		synchronized (this) {
			if (role != Role.LEADER || !inFlight.add(peer)) {
				return;
			}
			long next = nextIndex.get(peer);
			if (next <= raftLog.snapshotIndex()) {
				// The follower needs entries we already compacted: send the snapshot.
				DurableStore.SnapshotData snapshot = store.loadSnapshot();
				snapshotRequest = new InstallSnapshotRequest(currentTerm, settings.nodeId(),
						snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm(), snapshot.data());
			} else {
				long prevIndex = next - 1;
				appendRequest = new AppendEntriesRequest(currentTerm, settings.nodeId(), prevIndex,
						raftLog.termAt(prevIndex), raftLog.entriesFrom(next, settings.maxEntriesPerRequest()),
						commitIndex);
			}
		}
		if (snapshotRequest != null) {
			InstallSnapshotRequest request = snapshotRequest;
			transport.installSnapshot(peer, request).whenComplete((response, error) -> {
				onInstallSnapshotResponse(peer, request, response);
			});
		} else {
			AppendEntriesRequest request = appendRequest;
			transport.appendEntries(peer, request).whenComplete((response, error) -> {
				onAppendEntriesResponse(peer, request, response);
			});
		}
	}

	private void onAppendEntriesResponse(String peer, AppendEntriesRequest request, AppendEntriesResponse response) {
		boolean sendMore = false;
		synchronized (this) {
			inFlight.remove(peer);
			if (response == null) {
				return; // lost; the next heartbeat retries
			}
			if (response.term() > currentTerm) {
				stepDown(response.term());
				return;
			}
			if (role != Role.LEADER || currentTerm != request.term()) {
				return;
			}
			if (response.success()) {
				long match = Math.max(matchIndex.get(peer), response.matchIndex());
				matchIndex.put(peer, match);
				nextIndex.put(peer, match + 1);
				advanceCommitIndex();
				sendMore = match < raftLog.lastIndex();
			} else {
				// Log repair: jump back to where the follower's log diverges.
				long next = Math.max(1, Math.min(response.conflictIndex(), nextIndex.get(peer) - 1));
				nextIndex.put(peer, next);
				sendMore = true;
			}
		}
		if (sendMore) {
			replicateTo(peer);
		}
	}

	private void onInstallSnapshotResponse(String peer, InstallSnapshotRequest request,
			InstallSnapshotResponse response) {
		boolean sendMore = false;
		synchronized (this) {
			inFlight.remove(peer);
			if (response == null) {
				return;
			}
			if (response.term() > currentTerm) {
				stepDown(response.term());
				return;
			}
			if (role != Role.LEADER || currentTerm != request.term()) {
				return;
			}
			matchIndex.put(peer, Math.max(matchIndex.get(peer), request.lastIncludedIndex()));
			nextIndex.put(peer, request.lastIncludedIndex() + 1);
			sendMore = true;
		}
		if (sendMore) {
			replicateTo(peer);
		}
	}

	/**
	 * Commits the highest index N stored on a majority, but only if log[N] is from the
	 * current term (Raft paper, 5.4.2 / Figure 8). Earlier entries commit with it.
	 */
	private void advanceCommitIndex() {
		for (long n = raftLog.lastIndex(); n > commitIndex; n--) {
			if (raftLog.termAt(n) != currentTerm) {
				break; // older terms are never committed by counting replicas
			}
			int replicas = 1;
			for (long match : matchIndex.values()) {
				if (match >= n) {
					replicas++;
				}
			}
			if (replicas >= settings.majority()) {
				commitIndex = n;
				applyCommitted();
				return;
			}
		}
	}

	// ------------------------------------------------------------------ replication (follower)

	public synchronized AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
		if (request.term() < currentTerm) {
			return new AppendEntriesResponse(currentTerm, false, 0, 0);
		}
		// A valid leader exists for this term: candidates and stale leaders step down.
		if (request.term() > currentTerm || role != Role.FOLLOWER) {
			stepDown(request.term());
		}
		leaderId = request.leaderId();
		resetElectionDeadline();

		long prevIndex = request.prevLogIndex();
		if (prevIndex < raftLog.snapshotIndex()) {
			// Already compacted, therefore committed: ask for entries after our snapshot.
			return new AppendEntriesResponse(currentTerm, false, 0, raftLog.snapshotIndex() + 1);
		}
		if (prevIndex > raftLog.lastIndex()) {
			return new AppendEntriesResponse(currentTerm, false, 0, raftLog.lastIndex() + 1);
		}
		if (raftLog.termAt(prevIndex) != request.prevLogTerm()) {
			return new AppendEntriesResponse(currentTerm, false, 0, raftLog.firstIndexOfTerm(prevIndex));
		}

		// Log Matching: delete a conflicting suffix, then append what is missing.
		boolean truncated = false;
		List<LogEntry> appended = new ArrayList<>();
		for (LogEntry entry : request.entries()) {
			long existingTerm = raftLog.termAt(entry.index());
			if (existingTerm != -1 && existingTerm != entry.term()) {
				raftLog.truncateFrom(entry.index());
				truncated = true;
			}
			if (entry.index() > raftLog.lastIndex()) {
				raftLog.append(entry);
				appended.add(entry);
			}
		}
		if (truncated) {
			store.rewriteLog(raftLog.all());
		} else {
			store.appendEntries(appended);
		}

		long lastNewIndex = prevIndex + request.entries().size();
		long newCommit = Math.min(request.leaderCommit(), lastNewIndex);
		if (newCommit > commitIndex) {
			commitIndex = newCommit;
			applyCommitted();
		}
		return new AppendEntriesResponse(currentTerm, true, lastNewIndex, 0);
	}

	public synchronized InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
		if (request.term() < currentTerm) {
			return new InstallSnapshotResponse(currentTerm);
		}
		if (request.term() > currentTerm || role != Role.FOLLOWER) {
			stepDown(request.term());
		}
		leaderId = request.leaderId();
		resetElectionDeadline();
		if (request.lastIncludedIndex() <= raftLog.snapshotIndex() || request.lastIncludedIndex() <= lastApplied) {
			return new InstallSnapshotResponse(currentTerm); // we already have this state
		}
		store.saveSnapshot(request.lastIncludedIndex(), request.lastIncludedTerm(), request.data());
		if (raftLog.termAt(request.lastIncludedIndex()) == request.lastIncludedTerm()) {
			raftLog.compactUpTo(request.lastIncludedIndex(), request.lastIncludedTerm()); // keep the suffix
		} else {
			raftLog.resetToSnapshot(request.lastIncludedIndex(), request.lastIncludedTerm());
		}
		store.rewriteLog(raftLog.all());
		stateMachine.restore(request.data());
		commitIndex = Math.max(commitIndex, request.lastIncludedIndex());
		lastApplied = request.lastIncludedIndex();
		applyCommitted();
		return new InstallSnapshotResponse(currentTerm);
	}

	// ------------------------------------------------------------------ applying and snapshots

	private void applyCommitted() {
		while (lastApplied < commitIndex) {
			lastApplied++;
			LogEntry entry = raftLog.entry(lastApplied);
			stateMachine.apply(entry.command());
			completePending(entry);
		}
		if (lastApplied - raftLog.snapshotIndex() >= settings.snapshotThreshold()) {
			takeSnapshot();
		}
	}

	private void takeSnapshot() {
		long index = lastApplied;
		long term = raftLog.termAt(index);
		store.saveSnapshot(index, term, stateMachine.copy());
		raftLog.compactUpTo(index, term);
		store.rewriteLog(raftLog.all());
		log.fine(() -> settings.nodeId() + " snapshot at index " + index);
	}

	private void completePending(LogEntry applied) {
		Pending waiting = pending.remove(applied.index());
		if (waiting == null) {
			return;
		}
		if (waiting.term() == applied.term()) {
			waiting.future().complete(null);
		} else {
			// Our entry was overwritten by another leader's entry at the same index.
			waiting.future().completeExceptionally(new NotLeaderException(leaderId));
		}
	}

	private void failPending(RuntimeException reason) {
		pending.values().forEach(p -> p.future().completeExceptionally(reason));
		pending.clear();
	}

	private void persistMeta() {
		store.saveMeta(currentTerm, votedFor);
	}

	private LogEntry appendLocally(Command command) {
		LogEntry entry = raftLog.append(currentTerm, command);
		store.appendEntries(List.of(entry));
		return entry;
	}

	// ------------------------------------------------------------------ client API

	/**
	 * Replicates a write and waits until it is committed and applied.
	 *
	 * @throws NotLeaderException if this node is not the leader (or loses leadership)
	 * @throws TimeoutException   if the entry is not committed in time (e.g. no majority)
	 */
	public void submit(Command command, Duration timeout) throws TimeoutException {
		CompletableFuture<Void> future;
		synchronized (this) {
			if (role != Role.LEADER) {
				throw new NotLeaderException(leaderId);
			}
			LogEntry entry = appendLocally(command);
			future = new CompletableFuture<>();
			pending.put(entry.index(), new Pending(entry.term(), future));
			advanceCommitIndex(); // commits immediately in a single-node cluster
		}
		for (String peer : settings.peers()) {
			replicateTo(peer);
		}
		try {
			future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while waiting for commit", e);
		} catch (ExecutionException e) {
			if (e.getCause() instanceof RuntimeException runtime) {
				throw runtime;
			}
			throw new IllegalStateException(e.getCause());
		}
	}

	/**
	 * Reads from the leader's state machine. The leader must have committed an entry
	 * in its current term first, so it has applied everything committed before it.
	 * Not fully linearizable: a leader cut off by a partition can serve a stale read
	 * until it notices (ReadIndex would close that gap; see README).
	 */
	public synchronized String read(String key) {
		if (role != Role.LEADER) {
			throw new NotLeaderException(leaderId);
		}
		if (raftLog.termAt(commitIndex) != currentTerm) {
			throw new NotLeaderException(null); // new leader still catching up
		}
		return stateMachine.get(key);
	}

	public synchronized ClusterStatus status() {
		return new ClusterStatus(settings.nodeId(), role, currentTerm, votedFor, leaderId, commitIndex, lastApplied,
				raftLog.lastIndex(), raftLog.lastTerm(), raftLog.snapshotIndex(), stateMachine.size());
	}

	/** For tests: the value applied on this node, regardless of role. */
	public synchronized String localValue(String key) {
		return stateMachine.get(key);
	}
}
