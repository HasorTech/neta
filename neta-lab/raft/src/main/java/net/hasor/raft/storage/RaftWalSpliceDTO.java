/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.util.List;
import java.util.Objects;

/** A suffix replacement and commit index decoded from a splice record. */
record RaftWalSpliceDTO(long from, long commit, List<RaftLogEntryRecord> entries) {
    RaftWalSpliceDTO(long from, long commit, List<RaftLogEntryRecord> entries) {
        this.from = from;
        this.commit = commit;
        this.entries = List.copyOf(entries);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftWalSpliceDTO other && this.from == other.from && this.commit == other.commit && Objects.equals(this.entries, other.entries);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.from);
        hash = 31 * hash + Long.hashCode(this.commit);
        hash = 31 * hash + Objects.hashCode(this.entries);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftWalSpliceDTO[from=" + this.from + ", commit=" + this.commit + ", entries=" + this.entries + "]";
    }
}
