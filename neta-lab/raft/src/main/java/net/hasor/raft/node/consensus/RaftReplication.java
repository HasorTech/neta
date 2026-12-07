/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.storage.RaftLog;
import net.hasor.raft.storage.RaftLogEntryRecord;
import net.hasor.raft.storage.RaftSnapshotRecord;
import net.hasor.raft.transport.model.*;

/** Leader-side replication, quorum contact and commit decisions. */
final class RaftReplication {
    private final int                           majority;
    private final long                          heartbeatNanos;
    private final RaftNodeController            node;
    private final Map<String, RaftPeerProgress> peers = new LinkedHashMap<>();

    public RaftReplication(RaftNodeController node, int majority, int heartbeatMillis) {
        this.node = node;
        this.majority = majority;
        this.heartbeatNanos = TimeUnit.MILLISECONDS.toNanos(heartbeatMillis);
        for (String voter : node.peerIds()) {
            peers.put(voter, new RaftPeerProgress(voter));
        }
    }

    public void resetProgress() {
        long nextIndex = node.log().lastIndex() + 1;
        for (RaftPeerProgress peer : peers.values()) {
            peer.nextIndex = nextIndex;
            peer.matchIndex = 0;
            peer.snapshotIndex = 0;
            peer.snapshotOffset = 0;
            peer.contacted = false;
            peer.sent = false;
        }
    }

    public boolean hasRecentQuorum(long now, long window) {
        int reachable = 1;
        for (RaftPeerProgress peer : peers.values()) {
            if (peer.contacted && now - peer.lastContact < window) {
                reachable++;
            }
        }
        return reachable >= majority;
    }

    public void onReply(String voter, RaftRequest request, RaftReply reply) {
        RaftPeerProgress peer = peers.get(voter);
        peer.contacted = true;
        peer.lastContact = System.nanoTime();
        if (request.kind == RaftRpcKind.APPEND) {
            onAppendReply(peer, (RaftRequest4Append) request, reply);
        } else {
            onSnapshotReply(peer, (RaftRequest4Snapshot) request, reply);
        }
    }

    public void replicate(long now, BiPredicate<String, RaftRequest> send) {
        RaftLog log = node.log();
        for (RaftPeerProgress peer : peers.values()) {
            if (!node.canSend(peer.id, now)) {
                continue;
            }
            long commit = node.commitIndex();
            boolean hasEntries = peer.nextIndex <= log.lastIndex();
            boolean commitAdvanced = peer.sentCommit < commit;
            boolean heartbeatDue = !peer.sent || now - peer.lastSent >= heartbeatNanos;
            boolean shouldSend = hasEntries || commitAdvanced || heartbeatDue;
            if (!shouldSend) {
                continue;
            }
            RaftSnapshotRecord snapshot = log.snapshot();
            boolean needsSnapshot = peer.nextIndex <= snapshot.index();
            RaftRequest request = needsSnapshot ? snapshotChunk(peer, snapshot) : appendBatch(peer, log, commit);
            if (send.test(peer.id, request)) {
                peer.lastSent = now;
                peer.sent = true;
                peer.sentCommit = commit;
            }
        }
    }

    private RaftRequest4Append appendBatch(RaftPeerProgress peer, RaftLog log, long commit) {
        long previous = peer.nextIndex - 1;
        List<RaftLogEntryDTO> entries = new ArrayList<>();
        // Reserve room for the frame envelope and AppendEntries fields.
        int remaining = RaftConstants.MAX_FRAME - RaftConstants.MAX_CLUSTER_ID_BYTES - RaftConstants.MAX_NODE_ID_BYTES - 128;
        for (long index = peer.nextIndex; index <= log.lastIndex() && entries.size() < RaftConstants.MAX_ENTRIES; index++) {
            RaftLogEntryRecord entry = log.entry(index);
            int size = entry.encodedSize();
            if (size > remaining) {
                break;
            }
            remaining -= size;
            entries.add(new RaftLogEntryDTO(entry.term(), entry.command()));
        }
        return new RaftRequest4Append(previous, log.termAt(previous), commit, entries);
    }

    private RaftRequest4Snapshot snapshotChunk(RaftPeerProgress peer, RaftSnapshotRecord snapshot) {
        if (peer.snapshotIndex != snapshot.index()) {
            peer.snapshotIndex = snapshot.index();
            peer.snapshotOffset = 0;
        }
        int offset = peer.snapshotOffset;
        int end = Math.min(offset + RaftConstants.SNAPSHOT_CHUNK, snapshot.size());
        return new RaftRequest4Snapshot(snapshot.index(), snapshot.term(), snapshot.size(), offset, snapshot.copyRange(offset, end));
    }

    private void onAppendReply(RaftPeerProgress peer, RaftRequest4Append request, RaftReply reply) {
        if (reply.accepted()) {
            if (reply.position() == request.lastIndex()) {
                matched(peer, request.lastIndex());
            }
            return;
        }
        RaftLog log = node.log();
        long lastConflict = reply.conflictTerm() == 0 ? -1 : log.lastIndexOfTerm(reply.conflictTerm());
        long next = lastConflict < 0 ? reply.position() : lastConflict + 1;
        // A follower may already have compacted beyond prevIndex. Its hint then moves nextIndex forward.
        boolean wouldAdvanceOnConflict = reply.conflictTerm() != 0 && next > peer.nextIndex;
        if (next == peer.nextIndex || wouldAdvanceOnConflict) {
            next = peer.nextIndex - 1;
        }
        peer.nextIndex = Math.max(peer.matchIndex + 1, Math.min(next, log.lastIndex() + 1));
    }

    private void onSnapshotReply(RaftPeerProgress peer, RaftRequest4Snapshot request, RaftReply reply) {
        long offset = reply.position();
        boolean snapshotComplete = reply.accepted() && offset == request.totalSize;
        boolean chunkAccepted = reply.accepted() && offset == request.endOffset();
        boolean canResume = !reply.accepted() && offset < request.totalSize && offset % RaftConstants.SNAPSHOT_CHUNK == 0;
        if (snapshotComplete) {
            matched(peer, request.index);
            peer.snapshotIndex = 0;
            peer.snapshotOffset = 0;
        } else if (chunkAccepted || canResume) {
            peer.snapshotOffset = (int) offset;
        }
    }

    private void matched(RaftPeerProgress peer, long index) {
        peer.matchIndex = Math.max(peer.matchIndex, index);
        peer.nextIndex = peer.matchIndex + 1;
    }

    /** Returns the current commit index if no current-term index has reached a majority. */
    public long findCommitIndex() {
        long[] indices = new long[peers.size() + 1];
        int position = 0;
        for (RaftPeerProgress peer : peers.values()) {
            indices[position++] = peer.matchIndex;
        }
        RaftLog log = node.log();
        indices[position] = log.lastIndex();
        Arrays.sort(indices);
        long majorityIndex = indices[indices.length - majority];
        long currentCommit = node.commitIndex();
        if (majorityIndex <= currentCommit) {
            return currentCommit;
        }
        return log.termAt(majorityIndex) == node.term() ? majorityIndex : currentCommit;
    }

}
