/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import net.hasor.raft.model.RaftIdUtils;
import static net.hasor.raft.model.RaftConstants.MAX_SNAPSHOT;
import static net.hasor.raft.storage.RaftWalCodec.*;

/**
 * Owns one voter's durable term, vote, log, snapshot and commit index.
 * Serialize access to each instance, including reads through its live log view.
 * A WAL write or checkpoint I/O failure makes further writes unsafe. Close and
 * reopen to recover; until then reads expose the last successfully published state.
 */
public final class RaftStore implements AutoCloseable {
    /** Maximum number of entries in one atomic WAL splice. */
    public static final int                       MAX_SPLICE_ENTRIES = RaftWalCodec.MAX_SPLICE_ENTRIES;
    private final       RaftStorageIdentityRecord storageIdentity;
    private final       byte[]                    identity;
    private final       RaftWal                   wal;
    private final       RaftLog                   log                = new RaftLog();
    private             long                      term;
    private             String                    votedFor;
    private             long                      commit;
    private             long                      revision;
    private             IOException               writeFailure;
    private             boolean                   closed;

    /** Opens or initializes a store and holds exclusive ownership of its directory until closed. */
    public RaftStore(RaftStorageIdentityRecord storageIdentity, Path directory) throws IOException {
        this.storageIdentity = Objects.requireNonNull(storageIdentity, "storageIdentity");
        this.identity = identity(this.storageIdentity);
        this.wal = new RaftWal(Objects.requireNonNull(directory, "directory").toAbsolutePath());
        try {
            recover();
        } catch (IOException | RuntimeException | Error failure) {
            try {
                wal.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void recover() throws IOException {
        if (!wal.exists()) {
            checkpoint(log.snapshot(), List.of(), 0);
            return;
        }

        byte[] storedIdentity = wal.readCheckpointRecord();
        requireLogicalIdentity(storedIdentity);
        require(Arrays.equals(identity, storedIdentity), "Wrong Raft WAL cluster, node or voter set");
        restoreHardState(readHardState(wal.readCheckpointRecord()));
        if (wal.hasPublishedCheckpoint()) {
            byte[] snapshot = wal.readCheckpointRecord();
            require(snapshot != null && recordType(snapshot) == SNAPSHOT, "Missing published Raft snapshot");
            replay(snapshot);
        }
        for (byte[] record; (record = wal.readRecord()) != null; ) {
            replay(record);
        }
        wal.verifyDirectory();
    }

    private void replay(byte[] data) throws IOException {
        switch (recordType(data)) {
            case HARD_STATE -> restoreHardState(readHardState(data));
            case SPLICE -> {
                RaftWalSpliceDTO splice = readSplice(data);
                validateSplice(splice.from(), splice.entries(), splice.commit());
                log.replaceSuffix(splice.from(), splice.entries());
                commit = splice.commit();
            }
            case COMMIT -> {
                long index = readCommit(data);
                validateCommit(index);
                commit = index;
            }
            case SNAPSHOT -> {
                RaftSnapshotRecord snapshot = readSnapshot(data);
                boolean emptyLog = log.lastIndex() == 0;
                boolean validIndex = snapshot.index() > 0 && snapshot.index() < Long.MAX_VALUE;
                boolean validTerm = snapshot.term() > 0 && snapshot.term() <= term;
                require(emptyLog && validIndex && validTerm, "Invalid WAL snapshot");
                log.install(snapshot, false);
                commit = snapshot.index();
            }
            default -> throw new IOException("Unknown WAL record");
        }
    }

    private void restoreHardState(RaftWalHardStateDTO state) throws IOException {
        validateTerm(state.term(), state.vote());
        term = state.term();
        votedFor = state.vote();
    }

    /** Returns the live, read-only log view. */
    public RaftLog log() {
        return log;
    }

    public long term() {
        return term;
    }

    /** The node ID voted for in this term, or null before casting a vote. */
    public String votedFor() {
        return votedFor;
    }

    public long commit() {
        return commit;
    }

    public void saveTerm(long newTerm, String vote) throws IOException {
        ensureWritable();
        String member;
        try {
            member = vote == null ? null : RaftIdUtils.validateNodeId(vote);
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid durable term or vote", failure);
        }
        validateTerm(newTerm, member);
        append(hardState(newTerm, member), "term/vote, term=" + newTerm + ", vote=" + member);
        term = newTerm;
        votedFor = member;
    }

    private void validateTerm(long newTerm, String vote) throws IOException {
        boolean validTerm = newTerm >= term && newTerm < Long.MAX_VALUE;
        boolean voteFromMember = newTerm > 0 && vote != null && storageIdentity.voters().contains(vote);
        boolean validVote = vote == null || voteFromMember;
        boolean noVoteConflict = newTerm != term || votedFor == null || Objects.equals(votedFor, vote);
        require(validTerm && validVote && noVoteConflict, "Invalid durable term or vote");
    }

    /** Atomically replaces the suffix starting at an uncommitted index and persists the new commit index. */
    public void splice(long from, List<RaftLogEntryRecord> added, long newCommit) throws IOException {
        ensureWritable();
        validateSpliceCount(added.size());
        List<RaftLogEntryRecord> entries = List.copyOf(added);
        validateSplice(from, entries, newCommit);
        append(spliceRecord(from, entries, newCommit), "log entries, from=" + from + ", count=" + entries.size() + ", commit=" + newCommit);
        log.replaceSuffix(from, entries);
        commit = newCommit;
    }

    private void validateSplice(long from, List<RaftLogEntryRecord> added, long newCommit) throws IOException {
        int entryCount = added.size();
        boolean startsInUncommittedLog = from > commit && from <= log.lastIndex() + 1;
        boolean fitsIndexRange = from < Long.MAX_VALUE - entryCount;
        boolean validCommit = fitsIndexRange && newCommit >= commit && newCommit < from + entryCount;
        require(startsInUncommittedLog && validCommit, "Invalid WAL splice");
        long previous = log.termAt(from - 1);
        for (RaftLogEntryRecord entry : added) {
            validateEntry(entry.term(), entry.commandSize());
            require(entry.term() >= previous && entry.term() <= term, "Invalid WAL entry term");
            previous = entry.term();
        }
    }

    public void saveCommit(long index) throws IOException {
        ensureWritable();
        validateCommit(index);
        if (index != commit) {
            append(commitRecord(index), "commit index=" + index);
            commit = index;
        }
    }

    private void validateCommit(long index) throws IOException {
        require(index >= commit && index <= log.lastIndex(), "Invalid WAL commit index");
    }

    /**
     * Compacts through a committed log entry without changing commit. The caller
     * supplies a snapshot of the application state after applying exactly through that entry.
     */
    public void compactSnapshot(RaftSnapshotRecord next) throws IOException {
        validateLocalSnapshot(next);
        persistSnapshot(next, true, commit);
    }

    /**
     * Installs a complete leader snapshot past the local commit index. The caller
     * must first validate the snapshot through the Raft protocol.
     */
    public void installSnapshot(RaftSnapshotRecord next) throws IOException {
        validateIncomingSnapshot(next);
        persistSnapshot(next, log.termAt(next.index()) == next.term(), next.index());
    }

    public RaftCheckpoint reserveCheckpoint() throws IOException {
        ensureWritable();
        return new RaftCheckpoint(wal, wal.reserveGeneration());
    }

    /** Seals the previous segment at the same boundary captured for the new checkpoint. */
    public void stageLocalCheckpoint(RaftCheckpoint checkpoint, RaftSnapshotRecord next) throws IOException {
        validateLocalSnapshot(next);
        checkpoint.capture(identity, term, votedFor, next, log.suffixAfter(next.index()), commit, revision, false);
        checkpoint.activateSegment();
    }

    public void stageIncomingCheckpoint(RaftCheckpoint checkpoint, RaftSnapshotRecord next) throws IOException {
        validateIncomingSnapshot(next);
        List<RaftLogEntryRecord> suffix = log.termAt(next.index()) == next.term() ? log.suffixAfter(next.index()) : List.of();
        checkpoint.capture(identity, term, votedFor, next, suffix, next.index(), revision, true);
    }

    public void completeLocalCheckpoint(RaftCheckpoint checkpoint) throws IOException {
        validateLocalSnapshot(checkpoint.snapshot());
        log.install(checkpoint.snapshot(), true);
    }

    /** Applies a prepared leader checkpoint only if no durable mutation intervened. */
    public boolean completeIncomingCheckpoint(RaftCheckpoint checkpoint) throws IOException {
        ensureWritable();
        if (checkpoint.revision() != revision) {
            return false;
        }

        RaftSnapshotRecord next = checkpoint.snapshot();
        validateIncomingSnapshot(next);
        try {
            checkpoint.publish();
            checkpoint.activateSegment();
        } catch (IOException failure) {
            writeFailure = failure;
            throw failure;
        }
        log.install(next, log.termAt(next.index()) == next.term());
        commit = next.index();
        revision++;
        return true;
    }

    private void validateLocalSnapshot(RaftSnapshotRecord next) throws IOException {
        ensureWritable();
        validateSnapshot(next);
        require(next.index() <= commit && log.termAt(next.index()) == next.term(), "Snapshot must match a committed local entry");
    }

    private void validateIncomingSnapshot(RaftSnapshotRecord next) throws IOException {
        ensureWritable();
        validateSnapshot(next);
        require(next.index() > commit && next.term() >= log.termAt(commit), "Snapshot must extend the committed log");
    }

    private void validateSnapshot(RaftSnapshotRecord next) throws IOException {
        boolean advancesSnapshot = next.index() > log.snapshot().index() && next.index() < Long.MAX_VALUE;
        boolean validTerm = next.term() > 0 && next.term() <= term;
        boolean fitsSizeLimit = next.size() <= MAX_SNAPSHOT;
        require(advancesSnapshot && validTerm && fitsSizeLimit, "Invalid snapshot");
    }

    private void persistSnapshot(RaftSnapshotRecord next, boolean keepSuffix, long newCommit) throws IOException {
        List<RaftLogEntryRecord> suffix = keepSuffix ? log.suffixAfter(next.index()) : List.of();
        checkpoint(next, suffix, newCommit);
        log.install(next, keepSuffix);
        commit = newCommit;
        revision++;
    }

    private void ensureWritable() throws IOException {
        require(!closed, "Raft store is closed");
        if (writeFailure != null) {
            throw new IOException("Raft store requires close and reopen after a WAL write failed", writeFailure);
        }
    }

    private void append(byte[] payload, String summary) throws IOException {
        try {
            wal.append(payload, summary);
            revision++;
        } catch (IOException failure) {
            writeFailure = failure;
            throw failure;
        }
    }

    private void checkpoint(RaftSnapshotRecord next, List<RaftLogEntryRecord> suffix, long newCommit) throws IOException {
        try (var records = checkpointRecords(identity, term, votedFor, next, suffix, newCommit)) {
            wal.replaceCheckpoint(records);
        } catch (IOException failure) {
            writeFailure = failure;
            throw failure;
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            wal.close();
        }
    }
}
