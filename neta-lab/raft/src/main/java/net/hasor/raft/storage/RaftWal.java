/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import net.hasor.cobble.logging.Logger;
import static net.hasor.raft.storage.RaftWalCodec.*;

/** Owns the journal files, exclusive directory lock and atomic checkpoint replacement. */
final class RaftWal implements AutoCloseable {
    private static final Logger      LOGGER              = Logger.getLogger(RaftWal.class);
    private static final String      CHECKPOINT_PREFIX   = "raft.checkpoint.";
    private static final String      SEGMENT_PREFIX      = "raft.segment.";
    private static final int         SEGMENTED_WAL_GUARD = 0x4e525304;
    private final        Path        directory;
    private final        Path        wal;
    private final        FileChannel lockFile;
    private              FileLock    lock;
    private              FileChannel channel;
    private final        Deque<Path> replaySegments      = new ArrayDeque<>();
    private              long        generation;
    private              long        recoveredBase;
    private              boolean     replayingCheckpoint;

    public RaftWal(Path directory) throws IOException {
        createDirectories(directory);
        this.directory = directory;
        this.wal = directory.resolve("raft.wal");
        this.lockFile = FileChannel.open(directory.resolve("raft.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            openExisting();
        } catch (IOException | RuntimeException | Error failure) {
            try {
                close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void openExisting() throws IOException {
        try {
            lock = lockFile.tryLock();
        } catch (OverlappingFileLockException e) {
            throw new IOException("Raft directory is already in use: " + directory, e);
        }
        require(lock != null, "Raft directory is already in use: " + directory);
        var checkpoints = generations(CHECKPOINT_PREFIX);
        var segments = generations(SEGMENT_PREFIX);
        long base = checkpoints.isEmpty() ? 0 : checkpoints.lastKey();
        recoveredBase = base;
        generation = segments.isEmpty() ? base : Math.max(base, segments.lastKey());
        if (base > 0) {
            require(segments.containsKey(base), "Missing Raft WAL segment for checkpoint " + base);
            channel = openWal(checkpoints.get(base));
            replayingCheckpoint = true;
        } else if (!Files.notExists(wal, LinkOption.NOFOLLOW_LINKS)) {
            channel = openWal(wal);
        } else {
            require(segments.isEmpty(), "Missing base Raft WAL");
        }
        replaySegments.addAll(segments.tailMap(base, true).values());
    }

    public boolean exists() {
        return channel != null;
    }

    boolean hasPublishedCheckpoint() {
        return replayingCheckpoint;
    }

    public void verifyDirectory() throws IOException {
        forceDirectory(directory);
        if (recoveredBase > 0) {
            try {
                pruneBefore(recoveredBase);
            } catch (IOException cleanup) {
                LOGGER.warn("Cannot remove obsolete Raft WAL files after recovery", cleanup);
            }
        }
    }

    public void replaceCheckpoint(Stream<byte[]> records) throws IOException {
        if (generation > 0) {
            long next = reserveGeneration();
            prepareSegment(next);
            writeCheckpoint(next, records);
            publishCheckpoint(next);
            activateSegment(next);
            pruneBefore(next);
            return;
        }

        Path temporary = directory.resolve("raft.wal.tmp");
        writeCheckpoint(temporary, records);
        if (channel != null) {
            channel.close();
        }
        Files.move(temporary, wal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        forceDirectory(directory);
        channel = openWal(wal);
        channel.position(channel.size());
    }

    long reserveGeneration() {
        generation = Math.incrementExact(generation);
        return generation;
    }

    void prepareSegment(long next) throws IOException {
        Files.createFile(segment(next));
        forceDirectory(directory);
    }

    void activateSegment(long next) throws IOException {
        FileChannel opened = openWal(segment(next));
        try {
            channel.close();
        } catch (IOException failure) {
            try {
                opened.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        channel = opened;
    }

    void writeCheckpoint(long next, Stream<byte[]> records) throws IOException {
        writeCheckpoint(temporary(next), records);
    }

    private static void writeCheckpoint(Path temporary, Stream<byte[]> records) throws IOException {
        try (FileChannel target = FileChannel.open(temporary, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            var frames = records.iterator();
            while (frames.hasNext()) {
                writeRecord(target, frames.next());
            }
            flush(target, temporary, "checkpoint");
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    void publishCheckpoint(long next) throws IOException {
        Files.move(temporary(next), directory.resolve(CHECKPOINT_PREFIX + next), StandardCopyOption.ATOMIC_MOVE);
        forceDirectory(directory);
    }

    void pruneBefore(long next) throws IOException {
        replaceLegacyWalWithGuard();
        for (Path obsolete : generations(CHECKPOINT_PREFIX).headMap(next).values()) {
            Files.deleteIfExists(obsolete);
        }
        for (Path obsolete : generations(SEGMENT_PREFIX).headMap(next).values()) {
            Files.deleteIfExists(obsolete);
        }
        try (var paths = Files.newDirectoryStream(directory, CHECKPOINT_PREFIX + "*.tmp")) {
            for (Path abandoned : paths) {
                Files.deleteIfExists(abandoned);
            }
        }
    }

    private void replaceLegacyWalWithGuard() throws IOException {
        // Keep older binaries from silently creating an empty WAL after online compaction.
        int guardBytes = FRAME_HEADER_BYTES + Integer.BYTES + FRAME_CHECKSUM_BYTES;
        if (Files.exists(wal) && Files.size(wal) == guardBytes) {
            return;
        }

        Path temporary = directory.resolve("raft.wal.guard.tmp");
        byte[] guard = ByteBuffer.allocate(Integer.BYTES).putInt(SEGMENTED_WAL_GUARD).array();
        writeCheckpoint(temporary, Stream.of(guard));
        Files.move(temporary, wal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        forceDirectory(directory);
    }

    void discard(long next) throws IOException {
        Files.deleteIfExists(temporary(next));
        Files.deleteIfExists(segment(next));
    }

    private Path segment(long next) {
        return directory.resolve(SEGMENT_PREFIX + next);
    }

    private Path temporary(long next) {
        return directory.resolve(CHECKPOINT_PREFIX + next + ".tmp");
    }

    private TreeMap<Long, Path> generations(String prefix) throws IOException {
        var files = new TreeMap<Long, Path>();
        try (var paths = Files.newDirectoryStream(directory, prefix + "*")) {
            for (Path path : paths) {
                String name = path.getFileName().toString();
                String suffix = name.substring(prefix.length());
                if (suffix.endsWith(".tmp")) {
                    continue;
                }
                try {
                    long id = Long.parseLong(suffix);
                    require(id > 0 && suffix.equals(Long.toString(id)), "Invalid Raft WAL generation " + name);
                    files.put(id, path);
                } catch (NumberFormatException failure) {
                    throw new IOException("Invalid Raft WAL generation " + name, failure);
                }
            }
        }
        return files;
    }

    private static FileChannel openWal(Path path) throws IOException {
        return FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    public void append(byte[] payload, String summary) throws IOException {
        writeRecord(channel, payload);
        flush(channel, directory, summary);
    }

    private static void flush(FileChannel target, Path path, String summary) throws IOException {
        long started = System.nanoTime();
        target.force(true);
        long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        LOGGER.info("Raft WAL synced " + summary + ", path=" + path + ", flushMs=" + millis);
    }

    private static void writeRecord(FileChannel target, byte[] payload) throws IOException {
        ByteBuffer header = frameHeader(payload.length);
        ByteBuffer checksum = frameChecksum(payload);
        writeFully(target, header);
        writeFully(target, ByteBuffer.wrap(payload));
        writeFully(target, checksum);
    }

    public byte[] readCheckpointRecord() throws IOException {
        return readRecord(false);
    }

    public byte[] readRecord() throws IOException {
        while (true) {
            byte[] record = readRecord(!replayingCheckpoint);
            if (record != null || replaySegments.isEmpty()) {
                return record;
            }
            channel.close();
            channel = openWal(replaySegments.removeFirst());
            replayingCheckpoint = false;
        }
    }

    private byte[] readRecord(boolean allowTornTail) throws IOException {
        long start = channel.position();
        long remaining = channel.size() - start;
        if (remaining == 0) {
            return null;
        }
        if (remaining < FRAME_HEADER_BYTES) {
            return recoverIncompleteRecord(start, allowTornTail);
        }
        ByteBuffer header = ByteBuffer.allocate(FRAME_HEADER_BYTES);
        readFully(header);
        int length = frameLength(header.flip(), start);
        if (remaining < (long) FRAME_HEADER_BYTES + length + FRAME_CHECKSUM_BYTES) {
            return recoverIncompleteRecord(start, allowTornTail);
        }
        byte[] payload = new byte[length];
        readFully(ByteBuffer.wrap(payload));
        ByteBuffer checksum = ByteBuffer.allocate(FRAME_CHECKSUM_BYTES);
        readFully(checksum);
        verifyFrameChecksum(checksum.flip(), payload, start);
        return payload;
    }

    private byte[] recoverIncompleteRecord(long start, boolean allowTornTail) throws IOException {
        require(allowTornTail, "Incomplete Raft WAL checkpoint record at " + start);
        channel.truncate(start);
        flush(channel, directory, "repaired tail at offset " + start);
        return null;
    }

    private void readFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            if (channel.read(buffer) < 0) {
                throw new EOFException("WAL changed while reading");
            }
        }
    }

    private static void writeFully(FileChannel target, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            target.write(buffer);
        }
    }

    private static void createDirectories(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            createDirectories(directory.getParent());
            Files.createDirectories(directory);
            forceDirectory(directory.getParent());
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel parent = FileChannel.open(directory, StandardOpenOption.READ)) {
            parent.force(true);
        }
    }

    @Override
    public void close() throws IOException {
        try (FileChannel heldLock = lockFile; FileLock held = lock; FileChannel opened = channel) {
            // Each resource is released even if an earlier close fails.
        }
    }

}
