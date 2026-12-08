package com.cfs.backend.raft;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Disk persistence for the state Raft requires to survive a crash: currentTerm and
 * votedFor (file {@code meta}), the log ({@code raft.log}, one entry per line) and
 * the latest snapshot ({@code snapshot.bin}). Every write is fsynced before the
 * caller replies to an RPC; whole-file writes go through a temp file and an atomic
 * rename, so a crash never leaves a half-written file.
 */
public class DurableStore {

	public record Meta(long currentTerm, String votedFor) {
	}

	public record SnapshotData(long lastIncludedIndex, long lastIncludedTerm, Map<String, String> data) {
	}

	private static final String NULL = "-";

	private final Path dir;
	private final Path metaFile;
	private final Path logFile;
	private final Path snapshotFile;

	public DurableStore(Path dir) {
		this.dir = dir;
		this.metaFile = dir.resolve("meta");
		this.logFile = dir.resolve("raft.log");
		this.snapshotFile = dir.resolve("snapshot.bin");
		try {
			Files.createDirectories(dir);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	public Path dir() {
		return dir;
	}

	// ---- term and vote ----

	public void saveMeta(long currentTerm, String votedFor) {
		String text = currentTerm + "\n" + (votedFor == null ? NULL : votedFor) + "\n";
		writeAtomically(metaFile, text.getBytes(StandardCharsets.UTF_8));
	}

	public Meta loadMeta() {
		if (!Files.exists(metaFile)) {
			return new Meta(0, null);
		}
		try {
			List<String> lines = Files.readAllLines(metaFile, StandardCharsets.UTF_8);
			long term = Long.parseLong(lines.get(0).trim());
			String vote = lines.size() > 1 && !lines.get(1).trim().equals(NULL) ? lines.get(1).trim() : null;
			return new Meta(term, vote);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	// ---- log ----

	public void appendEntries(List<LogEntry> entries) {
		if (entries.isEmpty()) {
			return;
		}
		StringBuilder sb = new StringBuilder();
		for (LogEntry entry : entries) {
			sb.append(encode(entry)).append('\n');
		}
		try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
				StandardOpenOption.APPEND)) {
			ByteBuffer buffer = ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.UTF_8));
			while (buffer.hasRemaining()) {
				channel.write(buffer);
			}
			channel.force(true);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/** Replaces the log file (after truncation or compaction). */
	public void rewriteLog(List<LogEntry> entries) {
		StringBuilder sb = new StringBuilder();
		for (LogEntry entry : entries) {
			sb.append(encode(entry)).append('\n');
		}
		writeAtomically(logFile, sb.toString().getBytes(StandardCharsets.UTF_8));
	}

	public List<LogEntry> loadLog() {
		if (!Files.exists(logFile)) {
			return List.of();
		}
		try {
			List<LogEntry> entries = new ArrayList<>();
			for (String line : Files.readAllLines(logFile, StandardCharsets.UTF_8)) {
				if (!line.isBlank()) {
					entries.add(decode(line));
				}
			}
			return entries;
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	// ---- snapshot ----

	public void saveSnapshot(long lastIncludedIndex, long lastIncludedTerm, Map<String, String> data) {
		try {
			ByteArrayOutputStream bytes = new ByteArrayOutputStream();
			try (DataOutputStream out = new DataOutputStream(bytes)) {
				out.writeLong(lastIncludedIndex);
				out.writeLong(lastIncludedTerm);
				out.writeInt(data.size());
				for (Map.Entry<String, String> e : data.entrySet()) {
					writeString(out, e.getKey());
					writeString(out, e.getValue());
				}
			}
			writeAtomically(snapshotFile, bytes.toByteArray());
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	public SnapshotData loadSnapshot() {
		if (!Files.exists(snapshotFile)) {
			return null;
		}
		try (DataInputStream in = new DataInputStream(Files.newInputStream(snapshotFile))) {
			long index = in.readLong();
			long term = in.readLong();
			int size = in.readInt();
			Map<String, String> data = new HashMap<>();
			for (int i = 0; i < size; i++) {
				data.put(readString(in), readString(in));
			}
			return new SnapshotData(index, term, data);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	// ---- helpers ----

	private void writeAtomically(Path target, byte[] content) {
		Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
		try {
			try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
					StandardOpenOption.TRUNCATE_EXISTING)) {
				ByteBuffer buffer = ByteBuffer.wrap(content);
				while (buffer.hasRemaining()) {
					channel.write(buffer);
				}
				channel.force(true);
			}
			try {
				Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private static void writeString(DataOutputStream out, String value) throws IOException {
		if (value == null) {
			out.writeInt(-1);
			return;
		}
		byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
		out.writeInt(bytes.length);
		out.write(bytes);
	}

	private static String readString(DataInputStream in) throws IOException {
		int length = in.readInt();
		if (length < 0) {
			return null;
		}
		byte[] bytes = in.readNBytes(length);
		return new String(bytes, StandardCharsets.UTF_8);
	}

	static String encode(LogEntry entry) {
		Command c = entry.command();
		return entry.index() + "\t" + entry.term() + "\t" + c.op() + "\t" + b64(c.key()) + "\t" + b64(c.value());
	}

	static LogEntry decode(String line) {
		String[] parts = line.split("\t", -1);
		Command command = new Command(Command.Op.valueOf(parts[2]), unb64(parts[3]), unb64(parts[4]));
		return new LogEntry(Long.parseLong(parts[0]), Long.parseLong(parts[1]), command);
	}

	private static String b64(String value) {
		return value == null ? NULL : Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
	}

	private static String unb64(String value) {
		return NULL.equals(value) ? null : new String(Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
	}
}
