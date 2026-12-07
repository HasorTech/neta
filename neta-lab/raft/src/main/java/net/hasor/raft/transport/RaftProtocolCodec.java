/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import net.hasor.raft.model.RaftIdUtils;
import net.hasor.raft.transport.model.*;
import static net.hasor.raft.model.RaftConstants.*;

/** Versioned binary codec for Raft TCP frames. */
public final class RaftProtocolCodec {
    private static final int LOGICAL_ID_VERSION = 0x4e524604;

    private RaftProtocolCodec() {
    }

    public static byte[] encode(RaftMessage message) throws IOException {
        return encode(message, null);
    }

    static byte[] encodeIdentity(String clusterId, String sender) throws IOException {
        try (ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer().order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            writeIdentity(out, clusterId, sender);
            byte[] identity = new byte[out.writtenBytes()];
            out.flush();
            buffer.readBytes(identity);
            return identity;
        }
    }

    static byte[] encode(RaftMessage message, byte[] encodedIdentity) throws IOException {
        try (ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer().order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeInt(0);
            out.writeInt(LOGICAL_ID_VERSION);
            if (encodedIdentity == null) {
                writeIdentity(out, message.clusterId(), message.sender());
            } else {
                out.write(encodedIdentity);
            }
            out.writeLong(message.id());
            out.writeLong(message.term());
            if (message.reply() != null) {
                RaftReply reply = message.reply();
                out.writeByte(4 + reply.kind().ordinal());
                out.writeBoolean(reply.accepted());
                out.writeLong(reply.position());
                out.writeLong(reply.conflictTerm());
            } else {
                RaftRequest request = message.request();
                out.writeByte(1 + request.kind.ordinal());
                if (request instanceof RaftRequest4Vote vote) {
                    out.writeLong(vote.lastIndex);
                    out.writeLong(vote.lastTerm);
                } else if (request instanceof RaftRequest4Append append) {
                    out.writeLong(append.prevIndex);
                    out.writeLong(append.prevTerm);
                    out.writeLong(append.commitIndex);
                    out.writeInt(append.entries.size());
                    for (RaftLogEntryDTO entry : append.entries) {
                        writeEntry(out, entry);
                    }
                } else if (request instanceof RaftRequest4Snapshot snapshot) {
                    out.writeLong(snapshot.index);
                    out.writeLong(snapshot.snapshotTerm);
                    out.writeInt(snapshot.totalSize);
                    out.writeInt(snapshot.offset);
                    ByteBuffer chunk = snapshot.chunkView();
                    out.writeInt(chunk.remaining());
                    buffer.writeBuffer(chunk);
                } else {
                    throw new IOException("Unknown Raft request type");
                }
            }
            int frameLength = out.writtenBytes();
            int size = frameLength - Integer.BYTES;
            require(size <= MAX_FRAME, "Oversized Raft frame");
            // setInt32 is relative to the current writer mark.
            buffer.setInt32(0, size);
            out.flush();
            byte[] frame = new byte[frameLength];
            buffer.readBytes(frame);
            return frame;
        }
    }

    private static void writeIdentity(ByteBufOutputStream out, String clusterId, String sender) throws IOException {
        RaftIdUtils.writeClusterId(out, clusterId);
        require(sender != null, "Missing Raft sender node ID");
        RaftIdUtils.writeNodeId(out, sender);
    }

    public static RaftMessage decode(byte[] payload) throws IOException {
        try (ByteBuf buffer = ByteBuf.wrap(payload)) {
            return decode(buffer);
        }
    }

    // The Neta receive queue owns the frame and releases it after decoding.
    static RaftMessage decode(ByteBuf payload) throws IOException {
        require(payload.readableBytes() <= MAX_FRAME, "Oversized Raft frame");
        try (var in = new ByteBufInputStream(payload.order(ByteOrder.BIG_ENDIAN))) {
            int version = in.readInt();
            require(version == LOGICAL_ID_VERSION, "Unsupported Raft protocol version");
            String cluster = RaftIdUtils.readClusterId(in);
            String sender = RaftIdUtils.readNodeId(in);
            long id = in.readLong();
            long term = in.readLong();
            boolean validTerm = term > 0 && term < Long.MAX_VALUE;
            require(id > 0 && validTerm, "Invalid Raft envelope");
            int type = in.readUnsignedByte();
            RaftRequest request = null;
            RaftReply reply = null;
            switch (type) {
                case 1 -> {
                    long index = in.readLong();
                    long lastTerm = in.readLong();
                    checkIndexTerm(index, lastTerm, term);
                    request = new RaftRequest4Vote(index, lastTerm);
                }
                case 2 -> {
                    long index = in.readLong();
                    long prevTerm = in.readLong();
                    long commit = in.readLong();
                    int count = in.readInt();
                    checkIndexTerm(index, prevTerm, term);
                    boolean validCount = count >= 0 && count <= MAX_ENTRIES;
                    boolean entriesFitIndexRange = validCount && index < Long.MAX_VALUE - count;
                    boolean validCommit = commit >= 0 && commit < Long.MAX_VALUE;
                    require(entriesFitIndexRange && validCommit, "Invalid AppendEntries range");
                    List<RaftLogEntryDTO> entries = new ArrayList<>(count);
                    long entryTerm = prevTerm;
                    for (int i = 0; i < count; i++) {
                        RaftLogEntryDTO entry = readEntry(in);
                        require(entry.term() >= entryTerm && entry.term() <= term, "Invalid AppendEntries term");
                        entries.add(entry);
                        entryTerm = entry.term();
                    }
                    request = new RaftRequest4Append(index, prevTerm, commit, entries);
                }
                case 3 -> {
                    long index = in.readLong();
                    long snapshotTerm = in.readLong();
                    int total = in.readInt();
                    int offset = in.readInt();
                    int size = in.readInt();
                    checkIndexTerm(index, snapshotTerm, term);
                    boolean validTotalSize = total >= 0 && total <= MAX_SNAPSHOT;
                    boolean offsetInRange = offset >= 0 && offset <= total;
                    boolean alignedOffset = offset % SNAPSHOT_CHUNK == 0;
                    boolean matchesChunkSize = offsetInRange && size == Math.min(SNAPSHOT_CHUNK, total - offset);
                    boolean validChunkSize = matchesChunkSize && (size > 0 || total == 0);
                    require(index > 0 && validTotalSize && alignedOffset && validChunkSize, "Invalid snapshot chunk");
                    request = new RaftRequest4Snapshot(index, snapshotTerm, total, offset, readBytes(in, size));
                }
                case 4, 5, 6 -> {
                    RaftRpcKind kind = RaftRpcKind.values()[type - 4];
                    int flag = in.readUnsignedByte();
                    long position = in.readLong();
                    long conflictTerm = in.readLong();
                    boolean validPosition = position >= 0 && position < Long.MAX_VALUE;
                    boolean validVotePosition = kind != RaftRpcKind.VOTE || position == 0;
                    boolean validSnapshotOffset = kind != RaftRpcKind.SNAPSHOT || position <= MAX_SNAPSHOT;
                    boolean conflictTermInRange = conflictTerm >= 0 && conflictTerm <= term;
                    boolean canReportConflict = kind == RaftRpcKind.APPEND && flag == 0;
                    boolean validConflictTerm = conflictTermInRange && (canReportConflict || conflictTerm == 0);
                    require(flag <= 1 && validPosition && validVotePosition && validSnapshotOffset && validConflictTerm, "Invalid Raft reply");
                    reply = new RaftReply(kind, flag == 1, position, conflictTerm);
                }
                default -> throw new IOException("Unknown Raft message type");
            }
            require(in.available() == 0, "Trailing Raft frame bytes");
            return new RaftMessage(cluster, sender, id, term, request, reply);
        }
    }

    private static void checkIndexTerm(long index, long entryTerm, long currentTerm) throws IOException {
        boolean validIndex = index >= 0 && index < Long.MAX_VALUE;
        boolean validTerm = entryTerm >= 0 && entryTerm <= currentTerm;
        boolean zeroIndexMatchesTerm = (index == 0) == (entryTerm == 0);
        require(validIndex && validTerm && zeroIndexMatchesTerm, "Invalid Raft index/term pair");
    }

    private static void writeEntry(ByteBufOutputStream out, RaftLogEntryDTO entry) throws IOException {
        out.writeLong(entry.term());
        ByteBuffer command = entry.commandView();
        out.writeInt(command == null ? -1 : command.remaining());
        if (command != null) {
            out.buffer().writeBuffer(command);
        }
    }

    private static RaftLogEntryDTO readEntry(ByteBufInputStream in) throws IOException {
        long term = in.readLong();
        int size = in.readInt();
        boolean validCommandSize = size >= -1 && size <= MAX_COMMAND;
        require(term > 0 && validCommandSize, "Invalid log entry");
        return new RaftLogEntryDTO(term, size < 0 ? null : readBytes(in, size));
    }

    private static byte[] readBytes(ByteBufInputStream in, int size) throws IOException {
        require(size >= 0 && size <= in.available(), "Truncated Raft data");
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        return bytes;
    }

    static void require(boolean condition, String reason) throws IOException {
        if (!condition) {
            throw new IOException(reason);
        }
    }
}
