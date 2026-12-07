/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;
import java.nio.ByteBuffer;
import java.util.Objects;

/** Log entry carried by AppendEntries. Null denotes a leadership entry. */
public record RaftLogEntryDTO(long term, byte[] command) {
    public RaftLogEntryDTO(long term, byte[] command) {
        this.term = term;
        this.command = command == null ? null : command.clone();
    }

    /** Returns a read-only view of the command, or null for a leadership entry. */
    public ByteBuffer commandView() {
        return command == null ? null : ByteBuffer.wrap(command).asReadOnlyBuffer();
    }

    @Override
    public byte[] command() {
        return command == null ? null : command.clone();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftLogEntryDTO other && this.term == other.term && Objects.equals(this.command, other.command);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.command);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftLogEntryDTO[term=" + this.term + ", command=" + this.command + "]";
    }
}
