/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.IOException;
import java.util.List;

/** A checkpoint handed between the node and its single checkpoint worker. */
public final class RaftCheckpoint {
    private final RaftWal                  wal;
    private final long                     generation;
    private       byte[]                   identity;
    private       long                     term;
    private       String                   vote;
    private       RaftSnapshotRecord       snapshot;
    private       List<RaftLogEntryRecord> suffix;
    private       long                     commit;
    private       long                     revision;
    private       boolean                  incoming;
    private       boolean                  prepared;
    private       boolean                  active;
    private       boolean                  written;
    private       boolean                  published;

    RaftCheckpoint(RaftWal wal, long generation) {
        this.wal = wal;
        this.generation = generation;
    }

    public void prepareSegment() throws IOException {
        RaftWalCodec.require(!prepared, "Raft checkpoint segment was already prepared");
        wal.prepareSegment(generation);
        prepared = true;
    }

    void capture(byte[] identity, long term, String vote, RaftSnapshotRecord snapshot, List<RaftLogEntryRecord> suffix, long commit, long revision, boolean incoming) {
        this.identity = identity;
        this.term = term;
        this.vote = vote;
        this.snapshot = snapshot;
        this.suffix = List.copyOf(suffix);
        this.commit = commit;
        this.revision = revision;
        this.incoming = incoming;
    }

    public void write() throws IOException {
        RaftWalCodec.require(prepared && snapshot != null && !written, "Raft checkpoint is not ready to write");
        try (var records = RaftWalCodec.checkpointRecords(identity, term, vote, snapshot, suffix, commit)) {
            wal.writeCheckpoint(generation, records);
        }
        written = true;
        if (!incoming) {
            publish();
        }
    }

    void publish() throws IOException {
        RaftWalCodec.require(written && !published, "Raft checkpoint is not ready to publish");
        wal.publishCheckpoint(generation);
        published = true;
    }

    void activateSegment() throws IOException {
        RaftWalCodec.require(prepared && !active, "Raft checkpoint segment is not ready to activate");
        wal.activateSegment(generation);
        active = true;
    }

    public void prune() throws IOException {
        RaftWalCodec.require(active && published, "Raft checkpoint is not active");
        wal.pruneBefore(generation);
    }

    public void discard() throws IOException {
        RaftWalCodec.require(!active && !published, "Cannot discard a published or active Raft checkpoint");
        wal.discard(generation);
    }

    RaftSnapshotRecord snapshot() {
        return snapshot;
    }

    long revision() {
        return revision;
    }
}
