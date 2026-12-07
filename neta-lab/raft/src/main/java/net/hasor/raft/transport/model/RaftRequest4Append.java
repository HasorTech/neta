/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;
import java.util.List;

public final class RaftRequest4Append extends RaftRequest {
    public final long                  prevIndex;
    public final long                  prevTerm;
    public final long                  commitIndex;
    public final List<RaftLogEntryDTO> entries;

    public RaftRequest4Append(long prevIndex, long prevTerm, long commitIndex, List<RaftLogEntryDTO> entries) {
        super(RaftRpcKind.APPEND);
        this.prevIndex = prevIndex;
        this.prevTerm = prevTerm;
        this.commitIndex = commitIndex;
        this.entries = List.copyOf(entries);
    }

    public long lastIndex() {
        return prevIndex + entries.size();
    }
}
