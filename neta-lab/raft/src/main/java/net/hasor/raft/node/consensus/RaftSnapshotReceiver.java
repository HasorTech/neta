/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.transport.model.RaftReply;
import net.hasor.raft.transport.model.RaftRequest4Snapshot;
import net.hasor.raft.transport.model.RaftRpcKind;

/** Assembles a follower's incoming snapshot and installs it only after all chunks arrive. */
final class RaftSnapshotReceiver {
    private final RaftNodeController node;
    private       List<ByteBuffer>   chunks;
    private       List<ByteBuffer>   complete;
    private       int                received;
    private       long               snapshotIndex;
    private       long               snapshotTerm;
    private       int                totalSize;

    public RaftSnapshotReceiver(RaftNodeController node) {
        this.node = node;
    }

    public void reset() {
        chunks = null;
        complete = null;
    }

    public void discardCommittedTransfer() {
        if ((chunks != null || complete != null) && snapshotIndex <= node.commitIndex()) {
            reset();
        }
    }

    public RaftReply install(RaftRequest4Snapshot request) throws Exception {
        if (request.index <= node.commitIndex()) {
            discardCommittedTransfer();
            return new RaftReply(RaftRpcKind.SNAPSHOT, true, request.totalSize, 0);
        }
        boolean sameSnapshot = request.index == snapshotIndex && request.snapshotTerm == snapshotTerm;
        if (complete != null && sameSnapshot && request.totalSize == totalSize) {
            return installComplete(request);
        }

        boolean sameTransfer = chunks != null && sameSnapshot && request.totalSize == totalSize;
        if (!sameTransfer) {
            boolean olderTransfer = (chunks != null || complete != null) && request.index < snapshotIndex;
            if (request.offset != 0 || olderTransfer) {
                return new RaftReply(RaftRpcKind.SNAPSHOT, false, 0, 0);
            }
            snapshotIndex = request.index;
            snapshotTerm = request.snapshotTerm;
            totalSize = request.totalSize;
            complete = null;
            chunks = new ArrayList<>();
            received = 0;
        }
        if (request.offset != received) {
            return new RaftReply(RaftRpcKind.SNAPSHOT, false, received, 0);
        }
        chunks.add(request.chunkView());
        received = request.endOffset();
        if (received == request.totalSize) {
            complete = List.copyOf(chunks);
            chunks = null;
            return installComplete(request);
        }
        return new RaftReply(RaftRpcKind.SNAPSHOT, true, request.endOffset(), 0);
    }

    private RaftReply installComplete(RaftRequest4Snapshot request) throws Exception {
        List<ByteBuffer> snapshot = complete;
        node.installSnapshot(snapshotIndex, snapshotTerm, snapshot, () -> {
            if (complete == snapshot) {
                reset();
            }
        });
        // Retry the final chunk until the durable installation advances the local commit index.
        return new RaftReply(RaftRpcKind.SNAPSHOT, false, request.offset, 0);
    }

}
