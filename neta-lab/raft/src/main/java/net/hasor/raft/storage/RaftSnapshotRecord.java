/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBufOutputStream;

/** Application state snapshot with the last included log index and term. */
public record RaftSnapshotRecord(long index, long term, byte[] data) {
    public RaftSnapshotRecord(long index, long term, byte[] data) {
        this.index = index;
        this.term = term;
        this.data = Objects.requireNonNull(data, "snapshot data").clone();
    }

    public int size() {
        return data.length;
    }

    /** Returns a copy of the bytes in the interval [from, to). */
    public byte[] copyRange(int from, int to) {
        Objects.checkFromToIndex(from, to, data.length);
        return Arrays.copyOfRange(data, from, to);
    }

    void writeDataTo(ByteBufOutputStream out) throws IOException {
        out.write(data);
    }

    /** Returns a copy of the entire snapshot image. */
    @Override
    public byte[] data() {
        return data.clone();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof RaftSnapshotRecord other && this.index == other.index && this.term == other.term && Objects.equals(this.data, other.data);
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.index);
        hash = 31 * hash + Long.hashCode(this.term);
        hash = 31 * hash + Objects.hashCode(this.data);
        return hash;
    }

    @Override
    public String toString() {
        return "RaftSnapshotRecord[index=" + this.index + ", term=" + this.term + ", data=" + this.data + "]";
    }
}
