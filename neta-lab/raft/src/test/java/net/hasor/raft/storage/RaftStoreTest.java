/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.storage;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class RaftStoreTest {
    private static final String      CLUSTER = "storage-集群";
    private static final String      NODE_1  = "node-a";
    private static final String      NODE_2  = "node-b";
    private static final Set<String> MEMBERS = Set.of(NODE_1, NODE_2);

    @TempDir
    Path directory;

    private RaftStore openStore() throws IOException {
        return new RaftStore(new RaftStorageIdentityRecord(CLUSTER, NODE_1, MEMBERS), directory);
    }

    @Test
    void persistsVoteCommitAndMatchingSuffixAcrossCheckpoint() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(2, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[0]), new RaftLogEntryRecord(2, new byte[] { 2 }), new RaftLogEntryRecord(2, new byte[] { 3 })), 2);
            assertThrows(IOException.class, () -> store.saveTerm(2, NODE_2));
            assertThrows(IOException.class, () -> store.splice(2, List.of(new RaftLogEntryRecord(2, null)), 2));
            store.compactSnapshot(new RaftSnapshotRecord(1, 1, new byte[] { 7 }));
        }
        try (RaftStore recovered = openStore()) {
            assertEquals(2, recovered.term());
            assertEquals(NODE_1, recovered.votedFor());
            assertEquals(2, recovered.commit());
            assertEquals(1, recovered.log().snapshot().index());
            assertEquals(-1, recovered.log().termAt(0));
            assertArrayEquals(new byte[] { 7 }, recovered.log().snapshot().data());
            assertArrayEquals(new byte[] { 2 }, recovered.log().entry(2).command());
            assertArrayEquals(new byte[] { 3 }, recovered.log().entry(3).command());
            recovered.saveTerm(3, null);
            recovered.installSnapshot(new RaftSnapshotRecord(3, 3, new byte[0]));
            assertEquals(3, recovered.commit());
            assertEquals(3, recovered.log().lastIndex());
            assertEquals(3, recovered.log().termAt(3));
        }
        try (RaftStore recovered = openStore()) {
            assertEquals(3, recovered.commit());
            assertNull(recovered.votedFor());
            assertEquals(3, recovered.log().snapshot().term());
            assertEquals(0, recovered.log().snapshot().data().length);
        }
    }

    @Test
    void recoversIncompleteWalTailAndAppendsAfterTruncation() throws IOException {
        Path wal = directory.resolve("raft.wal");
        try (RaftStore store = openStore()) {
            store.saveTerm(3, NODE_2);
        }
        long originalLength = Files.size(wal);
        int hardStateSize = 1 + Long.BYTES + Short.BYTES + NODE_2.length();
        Files.write(wal, ByteBuffer.allocate(10).putInt(hardStateSize).putInt(~hardStateSize).putShort((short) 1).array(), StandardOpenOption.APPEND);
        try (RaftStore store = openStore()) {
            assertEquals(3, store.term());
            assertEquals(NODE_2, store.votedFor());
            assertEquals(originalLength, Files.size(wal));
            store.saveTerm(4, NODE_1);
        }
        Files.write(wal, new byte[] { 0, 0, 0 }, StandardOpenOption.APPEND);
        try (RaftStore store = openStore()) {
            assertEquals(4, store.term());
            assertEquals(NODE_1, store.votedFor());
        }
    }

    @Test
    void rejectsChecksumMismatchWrongOwnerWrongVoterSetAndConcurrentOpen() throws IOException {
        Path wal = directory.resolve("raft.wal");
        int voteRecordStart;
        try (RaftStore store = openStore()) {
            assertNull(store.votedFor());
            assertThrows(IOException.class, () -> openStore());
            assertThrows(IOException.class, () -> store.saveTerm(1, "node-unknown"));
            voteRecordStart = Math.toIntExact(Files.size(wal));
            store.saveTerm(1, NODE_2);
        }
        assertThrows(IOException.class, () -> new RaftStore(new RaftStorageIdentityRecord(CLUSTER, NODE_2, MEMBERS), directory));
        assertThrows(IOException.class, () -> new RaftStore(new RaftStorageIdentityRecord(CLUSTER + "-other", NODE_1, MEMBERS), directory));
        assertThrows(IOException.class, () -> new RaftStore(new RaftStorageIdentityRecord(CLUSTER, NODE_1, Set.of(NODE_1)), directory));
        byte[] original = Files.readAllBytes(wal);
        byte[] lengthCorruption = original.clone();
        lengthCorruption[voteRecordStart + 3] ^= 0x20;
        Files.write(wal, lengthCorruption);
        IOException invalidLength = assertThrows(IOException.class, () -> openStore());
        assertTrue(invalidLength.getMessage().contains("record length"));
        assertArrayEquals(lengthCorruption, Files.readAllBytes(wal));

        byte[] corrupted = original.clone();
        corrupted[corrupted.length - 1] ^= 1;
        Files.write(wal, corrupted);
        IOException mismatch = assertThrows(IOException.class, () -> openStore());
        assertTrue(mismatch.getMessage().contains("checksum"));
        assertArrayEquals(corrupted, Files.readAllBytes(wal));
    }

    @Test
    void validatesAndOwnsTheDurableIdentity() throws IOException {
        Set<String> members = new HashSet<>(MEMBERS);
        var identity = new RaftStorageIdentityRecord(CLUSTER, NODE_1, members);
        members.clear();
        assertEquals(NODE_1, identity.nodeId());
        assertEquals(MEMBERS, identity.voters());
        assertThrows(UnsupportedOperationException.class, () -> identity.voters().clear());
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(" ", NODE_1, MEMBERS));
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(CLUSTER, NODE_1, Set.of(NODE_2)));
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(CLUSTER, NODE_1, Set.of()));
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(CLUSTER, NODE_1, Set.of(NODE_1, "example.org:9202")));
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(CLUSTER, "Node-a", MEMBERS));
        try (RaftStore store = new RaftStore(identity, directory)) {
            store.saveTerm(1, NODE_2);
        }
        try (RaftStore store = openStore()) {
            assertEquals(NODE_2, store.votedFor());
        }
    }

    @Test
    void rejectsUnrecoverableWritesBeforeChangingTheWal() throws IOException {
        Path wal = directory.resolve("raft.wal");
        int maxCommand = 256 * 1024;
        try (RaftStore store = openStore()) {
            store.saveTerm(2, NODE_1);
            byte[] before = Files.readAllBytes(wal);
            assertThrows(IOException.class, () -> store.splice(1, List.of(), 0));
            assertThrows(IOException.class, () -> store.splice(1, Collections.nCopies(RaftStore.MAX_SPLICE_ENTRIES + 1, new RaftLogEntryRecord(1, null)), 0));
            assertThrows(IOException.class, () -> store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[maxCommand + 1])), 0));
            assertThrows(IOException.class, () -> store.splice(1, List.of(new RaftLogEntryRecord(0, null)), 0));
            assertThrows(IOException.class, () -> store.splice(1, List.of(new RaftLogEntryRecord(3, null)), 0));
            assertThrows(IOException.class, () -> store.splice(1, List.of(new RaftLogEntryRecord(2, null), new RaftLogEntryRecord(1, null)), 0));
            assertEquals(0, store.log().lastIndex());
            assertArrayEquals(before, Files.readAllBytes(wal));

            store.splice(1, Collections.nCopies(RaftStore.MAX_SPLICE_ENTRIES, new RaftLogEntryRecord(1, null)), 1);
            store.splice(2, List.of(new RaftLogEntryRecord(2, new byte[maxCommand])), 2);
        }
        try (RaftStore store = openStore()) {
            assertEquals(2, store.commit());
            assertEquals(2, store.log().lastIndex());
            assertNull(store.log().entry(1).command());
            assertEquals(maxCommand, store.log().entry(2).command().length);
        }
    }

    @Test
    void protectsCommandAndSnapshotBytesThroughCheckpointAndRecovery() throws IOException {
        byte[] image = { 4, 5 };
        byte[] command = { 7 };
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[0]), new RaftLogEntryRecord(1, command)), 2);
            command[0] = 8;
            store.log().entry(2).command()[0] = 9;
            assertArrayEquals(new byte[] { 7 }, store.log().entry(2).command());

            store.compactSnapshot(new RaftSnapshotRecord(1, 1, image));
            image[0] = 9;
            store.log().snapshot().data()[0] = 9;
            store.log().snapshot().copyRange(0, 1)[0] = 9;
            assertArrayEquals(new byte[] { 4, 5 }, store.log().snapshot().data());
        }
        try (RaftStore store = openStore()) {
            assertArrayEquals(new byte[] { 4, 5 }, store.log().snapshot().data());
            assertArrayEquals(new byte[] { 7 }, store.log().entry(2).command());
        }
    }

    @Test
    void compactionRequiresACommittedMatchAndRemoteInstallKeepsMatchingSuffix() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(3, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(2, null), new RaftLogEntryRecord(2, null), new RaftLogEntryRecord(3, new byte[] { 3 })), 1);
            assertThrows(IOException.class, () -> store.compactSnapshot(new RaftSnapshotRecord(2, 2, new byte[0])));
            assertThrows(IOException.class, () -> store.compactSnapshot(new RaftSnapshotRecord(1, 1, new byte[0])));
            assertThrows(IOException.class, () -> store.installSnapshot(new RaftSnapshotRecord(1, 2, new byte[0])));
            assertThrows(IOException.class, () -> store.installSnapshot(new RaftSnapshotRecord(2, 1, new byte[0])));
            store.compactSnapshot(new RaftSnapshotRecord(1, 2, new byte[0]));
            assertEquals(1, store.commit());
            store.installSnapshot(new RaftSnapshotRecord(2, 2, new byte[] { 2 }));
            assertEquals(2, store.commit());
            assertEquals(3, store.log().lastIndex());
        }
        try (RaftStore store = openStore()) {
            assertEquals(2, store.commit());
            assertEquals(2, store.log().snapshot().index());
            assertArrayEquals(new byte[] { 3 }, store.log().entry(3).command());
        }
    }

    @Test
    void failedCheckpointStopsWritesUntilReopened() throws IOException {
        Path temporary = directory.resolve("raft.wal.tmp");
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, null)), 1);

            Files.createDirectory(temporary);
            IOException cause = assertThrows(IOException.class, () -> store.compactSnapshot(new RaftSnapshotRecord(1, 1, new byte[0])));
            Files.delete(temporary);
            assertSame(cause, assertThrows(IOException.class, () -> store.saveTerm(2, null)).getCause());
            assertSame(cause, assertThrows(IOException.class, () -> store.saveCommit(1)).getCause());
            assertSame(cause, assertThrows(IOException.class, () -> store.installSnapshot(new RaftSnapshotRecord(2, 1, new byte[0]))).getCause());
            assertEquals(0, store.log().snapshot().index());
            assertEquals(1, store.commit());
        }
        try (RaftStore store = openStore()) {
            assertEquals(1, store.term());
            assertEquals(1, store.commit());
            assertEquals(0, store.log().snapshot().index());
            store.compactSnapshot(new RaftSnapshotRecord(1, 1, new byte[0]));
        }
        try (RaftStore store = openStore()) {
            assertEquals(1, store.log().snapshot().index());
        }
    }

    @Test
    void recoversAppendsFromTheNewSegmentBeforeCheckpointPublication() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[] { 1 })), 1);
            RaftCheckpoint checkpoint = store.reserveCheckpoint();
            checkpoint.prepareSegment();
            store.stageLocalCheckpoint(checkpoint, new RaftSnapshotRecord(1, 1, new byte[] { 1 }));
            store.splice(2, List.of(new RaftLogEntryRecord(1, new byte[] { 2 })), 2);
        }

        try (RaftStore recovered = openStore()) {
            assertEquals(0, recovered.log().snapshot().index());
            assertEquals(2, recovered.commit());
            assertArrayEquals(new byte[] { 1 }, recovered.log().entry(1).command());
            assertArrayEquals(new byte[] { 2 }, recovered.log().entry(2).command());
        }
    }

    @Test
    void publishedCheckpointReplaysTermChangesAndConflictingSuffixFromTheNewSegment() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[] { 1 }), new RaftLogEntryRecord(1, new byte[] { 2 })), 1);
            RaftCheckpoint checkpoint = store.reserveCheckpoint();
            checkpoint.prepareSegment();
            store.stageLocalCheckpoint(checkpoint, new RaftSnapshotRecord(1, 1, new byte[] { 1 }));

            store.saveTerm(2, NODE_2);
            store.splice(2, List.of(new RaftLogEntryRecord(2, new byte[] { 3 })), 2);
            checkpoint.write();
            store.completeLocalCheckpoint(checkpoint);
        }

        // Reopen before obsolete files are pruned.
        try (RaftStore recovered = openStore()) {
            assertEquals(1, recovered.log().snapshot().index());
            assertEquals(2, recovered.commit());
            assertEquals(2, recovered.term());
            assertEquals(NODE_2, recovered.votedFor());
            assertArrayEquals(new byte[] { 3 }, recovered.log().entry(2).command());
        }
    }

    @Test
    void staleIncomingCheckpointCannotReplaceNewlyCommittedLog() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            RaftCheckpoint checkpoint = store.reserveCheckpoint();
            checkpoint.prepareSegment();
            store.stageIncomingCheckpoint(checkpoint, new RaftSnapshotRecord(3, 1, new byte[] { 3 }));
            checkpoint.write();

            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[] { 1 })), 1);
            assertFalse(store.completeIncomingCheckpoint(checkpoint));
            checkpoint.discard();
        }

        try (RaftStore recovered = openStore()) {
            assertEquals(0, recovered.log().snapshot().index());
            assertEquals(1, recovered.commit());
            assertArrayEquals(new byte[] { 1 }, recovered.log().entry(1).command());
        }
    }

    @Test
    void refusesATornPublishedCheckpoint() throws IOException {
        try (RaftStore store = openStore()) {
            store.saveTerm(1, NODE_1);
            store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[] { 1 })), 1);
            RaftCheckpoint checkpoint = store.reserveCheckpoint();
            checkpoint.prepareSegment();
            store.stageLocalCheckpoint(checkpoint, new RaftSnapshotRecord(1, 1, new byte[] { 1 }));
            checkpoint.write();
            store.completeLocalCheckpoint(checkpoint);
            checkpoint.prune();
        }

        Path checkpoint = directory.resolve("raft.checkpoint.1");
        try (var channel = java.nio.channels.FileChannel.open(checkpoint, StandardOpenOption.WRITE)) {
            channel.truncate(channel.size() - 1);
        }
        assertThrows(IOException.class, this::openStore);
    }

    @Test
    void failedAppendStopsWritesAndCloseRemainsSafe() throws IOException {
        RaftStore store = openStore();
        try (store) {
            store.saveTerm(1, NODE_1);
            IOException cause;
            Thread.currentThread().interrupt();
            try {
                cause = assertThrows(IOException.class, () -> store.saveTerm(2, null));
            } finally {
                Thread.interrupted();
            }
            assertSame(cause, assertThrows(IOException.class, () -> store.saveTerm(3, NODE_2)).getCause());
            assertEquals(1, store.term());
        }
        store.close();
        assertTrue(assertThrows(IOException.class, () -> store.saveTerm(3, null)).getMessage().contains("closed"));
        try (RaftStore reopened = openStore()) {
            assertEquals(1, reopened.term());
            reopened.saveTerm(3, NODE_2);
        }
    }
}
