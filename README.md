# AtlasDB: Raft-Based Distributed Key-Value Store

AtlasDB is a key-value store built from scratch in Java 21 and Spring Boot. It replicates every write across a cluster with the [Raft consensus algorithm](https://raft.github.io/raft.pdf), so the data stays consistent and available as long as a majority of nodes are up.

## Architecture walkthrough

![AtlasDB architecture walkthrough (animated)](docs/media/atlasdb.gif)

*60 seconds: leader election, how a write is replicated and committed, surviving a leader crash, and snapshots with InstallSnapshot. [Watch the MP4 in higher quality](docs/media/atlasdb.mp4).*

The Raft core (`com.cfs.backend.raft`) is plain Java with no Spring dependency. Spring Boot only supplies the HTTP layer, which keeps the core testable: the test suite runs a real 3-node cluster in one JVM over an in-memory network that can partition nodes.

## What is implemented

| Raft feature | Where |
|--------------|-------|
| Leader election with randomized timeouts (300–600 ms), heartbeats every 75 ms | `RaftNode.tick`, `startElection` |
| Election restriction: votes only for candidates whose log is at least as up to date (last term, then last index) | `RaftNode.handleRequestVote` |
| Terms: any higher term in a request or response makes the node step down | `RaftNode.stepDown` |
| Log replication with the `prevLogIndex`/`prevLogTerm` consistency check and conflict truncation | `RaftNode.handleAppendEntries` |
| Fast log repair: followers return the first index of the conflicting term | `AppendEntriesResponse.conflictIndex` |
| Commit rule: an entry commits once on a majority **and** from the leader's current term; each new leader appends a no-op | `RaftNode.advanceCommitIndex`, `becomeLeader` |
| Persistence: `currentTerm`, `votedFor` and log entries are fsynced before replying; whole-file writes use temp file + atomic rename | `DurableStore` |
| Snapshots every 100 applied entries with log compaction | `RaftNode.takeSnapshot`, `RaftLog.compactUpTo` |
| InstallSnapshot for followers that fall behind the compacted log | `RaftNode.handleInstallSnapshot` |
| Parallel RPCs with 200 ms timeouts on virtual threads | `HttpTransport` |
| Client writes wait until committed and applied; followers redirect clients to the leader (HTTP 307) | `RaftNode.submit`, `ApiExceptionHandler` |

## Architecture

```
            client
              │  POST /kv  (followers answer 307 → leader)
              ▼
   ┌─────────────────────┐   AppendEntries / RequestVote / InstallSnapshot
   │ Leader (RaftNode)   │──────────────── HTTP + JSON ───────────────┐
   │  RaftLog            │                                            ▼
   │  StateMachine (map) │                                ┌─────────────────────┐
   │  DurableStore       │                                │ Followers           │
   └─────────────────────┘                                │  same components    │
     data/node-1/meta, raft.log, snapshot.bin             └─────────────────────┘
```

Write path: the leader appends the entry to its log (fsync), replicates it in parallel, commits it once a majority has it, applies it to the in-memory map, and only then answers the client.

## Run a 3-node cluster

```bash
cd Backend
./mvnw spring-boot:run -Dspring-boot.run.profiles=node1   # :8081
./mvnw spring-boot:run -Dspring-boot.run.profiles=node2   # :8082
./mvnw spring-boot:run -Dspring-boot.run.profiles=node3   # :8083
```

Each node keeps its data in `Backend/data/node-N/`. Delete those folders to start from an empty cluster.

## API

| Method | Path | Description |
|--------|------|-------------|
| POST | `/kv` | `{"key":"user","value":"aman"}`; returns after the write is committed |
| GET | `/kv/{key}` | Value from the leader (404 if missing) |
| DELETE | `/kv/{key}` | Delete a key (replicated like a write) |
| GET | `/cluster/status` | Role, term, leader, commit index, log and snapshot position |
| POST | `/raft/request-vote`, `/raft/append-entries`, `/raft/install-snapshot` | Node-to-node RPCs |

A follower answers client requests with `307 Temporary Redirect` and a `Location` pointing at the leader, so `curl -L` reaches the leader directly. With no leader elected yet it answers `503`; a write that cannot reach a majority in 3 s answers `504`.

```bash
curl -L -X POST localhost:8081/kv -H 'Content-Type: application/json' -d '{"key":"user","value":"aman"}'
curl -L localhost:8082/kv/user
curl localhost:8083/cluster/status
```

### Failover demo

1. Start all three nodes and write a few keys.
2. Find the leader with `/cluster/status` and stop it (Ctrl+C).
3. Within about a second, one of the others becomes leader in a higher term; writes keep working.
4. Restart the old leader: it rejoins as a follower, and its log is repaired from the new leader.

## Tests

```bash
cd Backend && ./mvnw verify
```

- `RaftClusterTest` runs 3 nodes over an in-memory network and checks:
  - exactly one leader per term;
  - replication to every node;
  - redirects from followers;
  - committed writes survive leader failure, while a write the isolated old leader could not replicate is discarded;
  - a candidate with a stale log is refused;
  - restart recovery from disk;
  - a lagging follower catching up through InstallSnapshot.
- `RaftLogTest` covers index arithmetic, truncation, compaction, and the on-disk format.
- `BackendApplicationTests` boots the Spring app and exercises the HTTP API and the RPC JSON round trip.

## Known limitations

- **Reads are served by the leader without ReadIndex.** A leader cut off by a partition can return stale data until it learns about the new term. Next step: ReadIndex (confirm leadership with a heartbeat round before answering).
- **No cluster membership changes.** The node list is static.
- **No client sessions.** If a write commits but the response is lost, a client retry applies it twice.
- **Snapshots copy the whole map, and InstallSnapshot sends it in one request.** That's fine for a learning-sized dataset; large states need chunked transfer.
- **No pre-vote or check-quorum.** A node that keeps getting partitioned can bump terms and disrupt a healthy leader.

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- etcd/raft, Apache Ratis
