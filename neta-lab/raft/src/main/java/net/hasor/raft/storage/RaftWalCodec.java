/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.zip.CRC32C;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import net.hasor.raft.model.RaftIdUtils;
import static net.hasor.raft.model.RaftConstants.MAX_COMMAND;
import static net.hasor.raft.model.RaftConstants.MAX_SNAPSHOT;

/** Encodes and decodes the WAL headers, checksums and versioned record payloads. */
final class RaftWalCodec {
    // Version 4 is reserved by the segmented WAL guard.
    private static final int LOGICAL_ID_VERSION   = 0x4e525305;
    static final         int HARD_STATE           = 1;
    static final         int SPLICE               = 2;
    static final         int COMMIT               = 3;
    static final         int SNAPSHOT             = 4;
    static final         int MAX_SPLICE_ENTRIES   = 64;
    static final         int FRAME_HEADER_BYTES   = 2 * Integer.BYTES;
    static final         int FRAME_CHECKSUM_BYTES = Integer.BYTES;
    private static final int MAX_RECORD_BYTES     = MAX_SNAPSHOT + 32;

    private RaftWalCodec() {
    }

    public static ByteBuffer frameHeader(int length) throws IOException {
        require(validRecordLength(length), "Invalid WAL record length: " + length);
        return ByteBuffer.allocate(FRAME_HEADER_BYTES).putInt(length).putInt(~length).flip();
    }

    public static int frameLength(ByteBuffer header, long offset) throws IOException {
        int length = header.getInt();
        int invertedLength = header.getInt();
        boolean validHeader = validRecordLength(length) && invertedLength == ~length;
        require(validHeader, "Invalid WAL record length at " + offset);
        return length;
    }

    public static ByteBuffer frameChecksum(byte[] payload) {
        return ByteBuffer.allocate(FRAME_CHECKSUM_BYTES).putInt(checksum(payload)).flip();
    }

    public static void verifyFrameChecksum(ByteBuffer expected, byte[] payload, long offset) throws IOException {
        require(expected.getInt() == checksum(payload), "WAL checksum mismatch at " + offset);
    }

    private static boolean validRecordLength(int size) {
        return size > 0 && size <= MAX_RECORD_BYTES;
    }

    private static int checksum(byte[] bytes) {
        CRC32C crc = new CRC32C();
        crc.update(bytes);
        return (int) crc.getValue();
    }

    public static byte[] identity(RaftStorageIdentityRecord identity) throws IOException {
        try (ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer().order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeInt(LOGICAL_ID_VERSION);
            RaftIdUtils.writeClusterId(out, identity.clusterId());
            RaftIdUtils.writeNodeId(out, identity.nodeId());
            out.writeInt(identity.voters().size());
            for (String voter : identity.voters()) {
                RaftIdUtils.writeNodeId(out, voter);
            }
            out.flush();
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        }
    }

    public static void requireLogicalIdentity(byte[] identity) throws IOException {
        require(identity != null && identity.length >= Integer.BYTES, "Missing or incomplete Raft WAL identity");
        try (var in = new ByteBufInputStream(ByteBuf.wrap(identity).order(ByteOrder.BIG_ENDIAN), true)) {
            int version = in.readInt();
            require(version == LOGICAL_ID_VERSION, "Unsupported Raft WAL identity version. Logical node IDs require a new data directory.");
        }
    }

    private static byte[] snapshotRecord(RaftSnapshotRecord snapshot) throws IOException {
        byte[] bytes = new byte[1 + 2 * Long.BYTES + Integer.BYTES + snapshot.size()];
        try (ByteBuf buffer = ByteBuf.wrap(bytes, true).order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeByte(SNAPSHOT);
            out.writeLong(snapshot.index());
            out.writeLong(snapshot.term());
            out.writeInt(snapshot.size());
            snapshot.writeDataTo(out);
        }
        return bytes;
    }

    public static byte[] hardState(long term, String vote) throws IOException {
        try (ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer().order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeByte(HARD_STATE);
            out.writeLong(term);
            RaftIdUtils.writeNodeId(out, vote);
            out.flush();
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        }
    }

    public static byte[] spliceRecord(long from, List<RaftLogEntryRecord> entries, long commit) throws IOException {
        try (ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer().order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeByte(SPLICE);
            out.writeLong(from);
            out.writeLong(commit);
            out.writeInt(entries.size());
            for (RaftLogEntryRecord entry : entries) {
                writeEntry(out, entry);
            }
            out.flush();
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return bytes;
        }
    }

    public static byte[] commitRecord(long commit) throws IOException {
        byte[] bytes = new byte[1 + Long.BYTES];
        try (ByteBuf buffer = ByteBuf.wrap(bytes, true).order(ByteOrder.BIG_ENDIAN)) {
            ByteBufOutputStream out = new ByteBufOutputStream(buffer);
            out.writeByte(COMMIT);
            out.writeLong(commit);
        }
        return bytes;
    }

    public static Stream<byte[]> checkpointRecords(byte[] identity, long term, String vote, RaftSnapshotRecord snapshot, List<RaftLogEntryRecord> suffix, long commit) throws IOException {
        Stream<byte[]> header = Stream.of(identity, hardState(term, vote));
        long snapshotIndex = snapshot.index();
        if (snapshotIndex > 0) {
            header = Stream.concat(header, Stream.of(snapshotRecord(snapshot)));
        }

        Stream<byte[]> suffixRecords = IntStream.range(0, suffix.size()).mapToObj(i -> checkpointEntry(snapshotIndex + 1 + i, suffix.get(i), snapshotIndex));
        Stream<byte[]> records = Stream.concat(header, suffixRecords);
        return commit > snapshotIndex ? Stream.concat(records, Stream.of(commitRecord(commit))) : records;
    }

    private static byte[] checkpointEntry(long index, RaftLogEntryRecord entry, long snapshotIndex) {
        try {
            return spliceRecord(index, List.of(entry), snapshotIndex);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    public static int recordType(byte[] record) throws IOException {
        if (record.length == 0) {
            throw new EOFException("Missing Raft WAL record type");
        }
        return Byte.toUnsignedInt(record[0]);
    }

    public static RaftWalHardStateDTO readHardState(byte[] record) throws IOException {
        boolean hasHardState = record != null && record.length > 0 && recordType(record) == HARD_STATE;
        require(hasHardState, "Missing checkpoint hard state");
        try (var in = openRecordBody(record)) {
            long term = in.readLong();
            String vote = RaftIdUtils.readOptionalNodeId(in);
            requireRecordEnd(in);
            return new RaftWalHardStateDTO(term, vote);
        }
    }

    public static RaftWalSpliceDTO readSplice(byte[] record) throws IOException {
        try (var in = openRecordBody(record)) {
            long from = in.readLong();
            long commit = in.readLong();
            int count = in.readInt();
            validateSpliceCount(count);
            List<RaftLogEntryRecord> entries = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                entries.add(readEntry(in));
            }
            requireRecordEnd(in);
            return new RaftWalSpliceDTO(from, commit, entries);
        }
    }

    public static long readCommit(byte[] record) throws IOException {
        try (var in = openRecordBody(record)) {
            long commit = in.readLong();
            requireRecordEnd(in);
            return commit;
        }
    }

    public static RaftSnapshotRecord readSnapshot(byte[] record) throws IOException {
        try (var in = openRecordBody(record)) {
            long index = in.readLong();
            long term = in.readLong();
            int size = in.readInt();
            require(size >= 0 && size <= MAX_SNAPSHOT, "Invalid WAL snapshot size");
            byte[] data = readBytes(in, size);
            requireRecordEnd(in);
            return new RaftSnapshotRecord(index, term, data);
        }
    }

    private static ByteBufInputStream openRecordBody(byte[] record) throws IOException {
        // Check the tag is present before taking ownership of a wrapped buffer.
        recordType(record);
        ByteBuf buffer = ByteBuf.wrap(record).order(ByteOrder.BIG_ENDIAN);
        buffer.skipReadableBytes(1);
        return new ByteBufInputStream(buffer, true);
    }

    private static void requireRecordEnd(ByteBufInputStream in) throws IOException {
        require(in.available() == 0, "Trailing WAL record bytes");
    }

    public static void validateSpliceCount(int count) throws IOException {
        require(count > 0 && count <= MAX_SPLICE_ENTRIES, "Invalid WAL entry count");
    }

    private static void writeEntry(ByteBufOutputStream out, RaftLogEntryRecord entry) throws IOException {
        out.writeLong(entry.term());
        entry.writeCommandTo(out);
    }

    private static RaftLogEntryRecord readEntry(ByteBufInputStream in) throws IOException {
        long term = in.readLong();
        int size = in.readInt();
        validateEntry(term, size);
        return new RaftLogEntryRecord(term, size < 0 ? null : readBytes(in, size));
    }

    public static void validateEntry(long term, int size) throws IOException {
        boolean validCommandSize = size >= -1 && size <= MAX_COMMAND;
        require(term > 0 && validCommandSize, "Invalid log entry");
    }

    private static byte[] readBytes(ByteBufInputStream in, int size) throws IOException {
        require(size >= 0 && size <= in.available(), "Truncated Raft data");
        byte[] bytes = new byte[size];
        in.readFully(bytes);
        return bytes;
    }

    public static void require(boolean condition, String reason) throws IOException {
        if (!condition) {
            throw new IOException(reason);
        }
    }
}
