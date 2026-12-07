/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;

import java.util.Objects;

/** A committed command or snapshot that has finished updating this node's application state. */
public record RaftApplied(long index, long term, byte[] command) {

    public RaftAppliedKind kind() {
        return command == null ? RaftAppliedKind.SNAPSHOT : RaftAppliedKind.COMMAND;
    }

    /** Return the term of the applied log entry or snapshot boundary. */
    @Override
    public long term() {
        return term;
    }

    /** Return a copy of the applied command, or null after a snapshot restore. */
    @Override
    public byte[] command() {
        return command == null ? null : command.clone();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftApplied other && this.index == other.index && this.term == other.term && Objects.equals(this.command, other.command);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.index);
        hash = 31 * hash + Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.command);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftApplied[index=" + this.index + ", term=" + this.term + ", command=" + this.command + "]";
    }
}
