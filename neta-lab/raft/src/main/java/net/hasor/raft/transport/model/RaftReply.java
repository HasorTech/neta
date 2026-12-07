/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;

import java.util.Objects;

/** A peer reply. Position is a log index for append replies and a byte offset for snapshot replies. */
public record RaftReply(RaftRpcKind kind, boolean accepted, long position, long conflictTerm) {

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftReply other && Objects.equals(this.kind, other.kind) && this.accepted == other.accepted && this.position == other.position && this.conflictTerm == other.conflictTerm;
    }

    @Override
    public int hashCode() {
        int hash = Objects.hashCode(this.kind);
        hash = 31 * hash + Boolean.hashCode(this.accepted);
        hash = 31 * hash + Long.hashCode(this.position);
        hash = 31 * hash + Long.hashCode(this.conflictTerm);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftReply[kind=" + this.kind + ", accepted=" + this.accepted + ", position=" + this.position + ", conflictTerm=" + this.conflictTerm + "]";
    }
}
