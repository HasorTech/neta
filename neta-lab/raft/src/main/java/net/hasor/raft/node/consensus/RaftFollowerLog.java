/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.storage.RaftLog;
import net.hasor.raft.storage.RaftLogEntryRecord;
import net.hasor.raft.transport.model.RaftLogEntryDTO;
import net.hasor.raft.transport.model.RaftReply;
import net.hasor.raft.transport.model.RaftRequest4Append;
import net.hasor.raft.transport.model.RaftRpcKind;

/** Validates AppendEntries and determines the follower's log and commit updates. */
final class RaftFollowerLog {
    private final RaftNodeController node;

    public RaftFollowerLog(RaftNodeController node) {
        this.node = node;
    }

    public RaftReply append(RaftRequest4Append request) throws IOException {
        RaftLog log = node.log();
        long snapshotIndex = log.snapshot().index();
        long localLastIndex = log.lastIndex();
        if (request.prevIndex < snapshotIndex) {
            return new RaftReply(RaftRpcKind.APPEND, false, snapshotIndex + 1, 0);
        }
        if (request.prevIndex > localLastIndex) {
            return new RaftReply(RaftRpcKind.APPEND, false, localLastIndex + 1, 0);
        }
        long localTerm = log.termAt(request.prevIndex);
        if (localTerm != request.prevTerm) {
            long conflictStart = log.firstIndexOfTermAt(request.prevIndex);
            return new RaftReply(RaftRpcKind.APPEND, false, conflictStart, localTerm);
        }
        long lastIndex = request.lastIndex();
        long leaderCommit = Math.min(request.commitIndex, lastIndex);
        long commit = Math.max(node.commitIndex(), leaderCommit);
        persistAppend(log, request, commit);
        return new RaftReply(RaftRpcKind.APPEND, true, lastIndex, 0);
    }

    private void persistAppend(RaftLog log, RaftRequest4Append request, long commit) throws IOException {
        for (int i = 0; i < request.entries.size(); i++) {
            long index = request.prevIndex + i + 1;
            RaftLogEntryDTO incoming = request.entries.get(i);
            if (log.termAt(index) != incoming.term()) {
                List<RaftLogEntryRecord> replacement = new ArrayList<>(request.entries.size() - i);
                for (RaftLogEntryDTO entry : request.entries.subList(i, request.entries.size())) {
                    replacement.add(new RaftLogEntryRecord(entry.term(), entry.command()));
                }
                node.replaceSuffix(index, replacement, commit);
                return;
            }
        }
        node.saveCommit(commit);
    }
}
