/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.IOException;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBufOutputStream;

/** A payload stored at a Raft log index. A null command represents the internal leadership entry. */
public record RaftLogEntryRecord(long term, byte[] command) {
    public RaftLogEntryRecord(long term, byte[] command) {
        this.term = term;
        this.command = command == null ? null : command.clone();
    }

    public int encodedSize() {
        return Long.BYTES + Integer.BYTES + Math.max(0, commandSize());
    }

    int commandSize() {
        return command == null ? -1 : command.length;
    }

    void writeCommandTo(ByteBufOutputStream out) throws IOException {
        out.writeInt(commandSize());
        if (command != null) {
            out.write(command);
        }
    }

    /** Returns a copy of the command, or null for a leadership entry. */
    @Override
    public byte[] command() {
        return command == null ? null : command.clone();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftLogEntryRecord other && this.term == other.term && Objects.equals(this.command, other.command);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.command);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftLogEntryRecord[term=" + this.term + ", command=" + this.command + "]";
    }
}
