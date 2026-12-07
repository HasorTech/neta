/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport.model;
import java.nio.ByteBuffer;

public final class RaftRequest4Snapshot extends RaftRequest {
    public final  long   index;
    public final  long   snapshotTerm;
    public final  int    totalSize;
    public final  int    offset;
    private final byte[] chunk;

    public RaftRequest4Snapshot(long index, long snapshotTerm, int totalSize, int offset, byte[] chunk) {
        super(RaftRpcKind.SNAPSHOT);
        this.index = index;
        this.snapshotTerm = snapshotTerm;
        this.totalSize = totalSize;
        this.offset = offset;
        this.chunk = chunk.clone();
    }

    public byte[] chunk() {
        return chunk.clone();
    }

    /** Returns a read-only view of the chunk. */
    public ByteBuffer chunkView() {
        return ByteBuffer.wrap(chunk).asReadOnlyBuffer();
    }

    public int endOffset() {
        return offset + chunk.length;
    }
}
