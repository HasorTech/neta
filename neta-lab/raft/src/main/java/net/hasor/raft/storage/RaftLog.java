/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.util.ArrayList;
import java.util.List;

/** Retained log and compacted boundary. Only RaftStore mutates this in-memory index. */
public final class RaftLog {
    private final List<RaftLogEntryRecord> entries  = new ArrayList<>();
    private       RaftSnapshotRecord       snapshot = new RaftSnapshotRecord(0, 0, new byte[0]);

    public RaftSnapshotRecord snapshot() {
        return snapshot;
    }

    public long lastIndex() {
        return snapshot.index() + entries.size();
    }

    public long termAt(long index) {
        if (index == snapshot.index()) {
            return snapshot.term();
        }
        return index > snapshot.index() && index <= lastIndex() ? entry(index).term() : -1;
    }

    public RaftLogEntryRecord entry(long index) {
        return entries.get(Math.toIntExact(index - snapshot.index() - 1));
    }

    public long firstIndexOfTermAt(long end) {
        long soughtTerm = termAt(end);
        long low = snapshot.index();
        long high = end;
        while (low < high) {
            long mid = low + (high - low) / 2;
            if (termAt(mid) < soughtTerm) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    public long lastIndexOfTerm(long soughtTerm) {
        long low = snapshot.index();
        long high = lastIndex();
        while (low < high) {
            long mid = high - (high - low) / 2;
            if (termAt(mid) > soughtTerm) {
                high = mid - 1;
            } else {
                low = mid;
            }
        }
        return termAt(low) == soughtTerm ? low : -1;
    }

    void replaceSuffix(long from, List<RaftLogEntryRecord> added) {
        entries.subList(Math.toIntExact(from - snapshot.index() - 1), entries.size()).clear();
        entries.addAll(added);
    }

    List<RaftLogEntryRecord> suffixAfter(long index) {
        return entries.subList(Math.toIntExact(index - snapshot.index()), entries.size());
    }

    void install(RaftSnapshotRecord next, boolean keepSuffix) {
        if (keepSuffix) {
            entries.subList(0, Math.toIntExact(next.index() - snapshot.index())).clear();
        } else {
            entries.clear();
        }
        snapshot = next;
    }
}
