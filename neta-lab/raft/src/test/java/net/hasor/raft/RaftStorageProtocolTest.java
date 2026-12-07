/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.CRC32C;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.storage.RaftStorageIdentityRecord;
import net.hasor.raft.storage.RaftStore;
import net.hasor.raft.transport.RaftProtocolCodec;
import net.hasor.raft.transport.RaftTransportConfig;
import net.hasor.raft.transport.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class RaftStorageProtocolTest {
    private static final String NODE_1 = "node-a";
    private static final String NODE_2 = "node-b";

    private final String                         cluster = "console-集群";
    private final Map<String, InetSocketAddress> voters  = Map.of(NODE_1, new InetSocketAddress("127.0.0.1", 35001), NODE_2, new InetSocketAddress("127.0.0.1", 35002));

    @TempDir
    Path directory;

    private static RaftStore openStore(RaftConfig config) throws IOException {
        return new RaftStore(new RaftStorageIdentityRecord(config.clusterId(), config.nodeId(), config.voters().keySet()), config.directory());
    }

    @Test
    void clusterAndLogicalNodeIdsUseBoundedText() throws IOException {
        String maxId = "集".repeat(85) + "a";
        assertDoesNotThrow(() -> new RaftConfig(maxId, NODE_1, directory).voters(voters));
        byte[] maxIdFrame = wire(new RaftMessage(maxId, NODE_2, 9, 3, new RaftRequest4Vote(0, 0), null));
        assertEquals(maxId, RaftProtocolCodec.decode(maxIdFrame).clusterId());
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(maxId + "a", NODE_1, directory));
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig("  ", NODE_1, directory));
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(String.valueOf((char) 0xd800), NODE_1, directory));

        byte[] malformed = payload(new RaftRequest4Vote(0, 0));
        malformed[Integer.BYTES + Short.BYTES] = (byte) 0x80;
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(malformed));
        ByteBuffer.wrap(malformed).putShort(Integer.BYTES, (short) (RaftConstants.MAX_CLUSTER_ID_BYTES + 1));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(malformed));

        String canonicalUuid = "71884043-b1f7-4cad-bfab-f41a505cd21a";
        RaftMessage uuidMessage = RaftProtocolCodec.decode(wire(new RaftMessage(canonicalUuid, NODE_2, 9, 3, new RaftRequest4Vote(0, 0), null)));
        assertEquals(canonicalUuid, uuidMessage.clusterId());
        assertEquals(NODE_2, uuidMessage.sender());

        String logicalId = "Node_b." + "x".repeat(RaftConstants.MAX_NODE_ID_BYTES - 7);
        var message = new RaftMessage("id", logicalId, 9, 3, new RaftRequest4Vote(0, 0), null);
        assertEquals(logicalId, RaftProtocolCodec.decode(wire(message)).sender());
        byte[] malformedSender = wire(message);
        int senderOffset = Integer.BYTES + Short.BYTES + "id".length();
        ByteBuffer.wrap(malformedSender).putShort(senderOffset, (short) (RaftConstants.MAX_NODE_ID_BYTES + 1));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(malformedSender));
        ByteBuffer.wrap(malformedSender).putShort(senderOffset, (short) 0);
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(malformedSender));
        byte[] invalidSender = wire(message);
        invalidSender[senderOffset + Short.BYTES] = ':';
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(invalidSender));
        assertThrows(IOException.class, () -> wire(new RaftMessage("id", "example.org:9202", 9, 3, new RaftRequest4Vote(0, 0), null)));
    }

    @Test
    void rejectsPriorWalAndRpcVersionsWithoutRewritingWal() throws IOException {
        Path wal = directory.resolve("raft.wal");
        byte[] clusterText = cluster.getBytes(StandardCharsets.UTF_8);
        for (int version : List.of(1, 2, 3)) {
            ByteBuffer identity = ByteBuffer.allocate(128);
            identity.putInt(0x4e525300 | version);
            if (version == 1) {
                identity.putLong(0x71884043b1f74cadL).putLong(0xbfabf41a505cd21aL);
            } else {
                identity.putShort((short) clusterText.length).put(clusterText);
            }
            if (version == 3) {
                byte[] first = "10.0.0.12:9201".getBytes(StandardCharsets.US_ASCII);
                byte[] second = "10.0.0.12:9202".getBytes(StandardCharsets.US_ASCII);
                identity.putShort((short) first.length).put(first).putInt(2);
                identity.putShort((short) first.length).put(first).putShort((short) second.length).put(second);
            } else {
                identity.putInt(1).putInt(2).putInt(1).putInt(2);
            }
            byte[] previousIdentity = frameWalRecord(Arrays.copyOf(identity.array(), identity.position()));
            byte[] previousVote = frameWalRecord(ByteBuffer.allocate(13).put((byte) 1).putLong(3).putInt(2).array());
            Files.write(wal, previousIdentity);
            Files.write(wal, previousVote, StandardOpenOption.APPEND);
            byte[] before = Files.readAllBytes(wal);
            IOException failure = assertThrows(IOException.class, () -> openStore(config()));
            assertTrue(failure.getMessage().contains("Unsupported Raft WAL identity version"), failure::getMessage);
            assertArrayEquals(before, Files.readAllBytes(wal));

            byte[] legacyFrame = ByteBuffer.allocate(4).putInt(0x4e524600 | version).array();
            IOException protocolFailure = assertThrows(IOException.class, () -> RaftProtocolCodec.decode(legacyFrame));
            assertTrue(protocolFailure.getMessage().contains("Unsupported Raft protocol version"), protocolFailure::getMessage);
        }

        Path checkpoint = directory.resolve("raft.checkpoint.1");
        Path segment = directory.resolve("raft.segment.1");
        byte[] previousCheckpoint = Files.readAllBytes(wal);
        Files.write(checkpoint, previousCheckpoint);
        Files.createFile(segment);
        IOException segmented = assertThrows(IOException.class, () -> openStore(config()));
        assertTrue(segmented.getMessage().contains("Unsupported Raft WAL identity version"), segmented::getMessage);
        assertArrayEquals(previousCheckpoint, Files.readAllBytes(checkpoint));
        assertArrayEquals(previousCheckpoint, Files.readAllBytes(wal));
        Files.delete(checkpoint);
        Files.delete(segment);

        byte[] incomplete = Arrays.copyOf(Files.readAllBytes(wal), 6);
        Files.write(wal, incomplete);
        IOException corrupt = assertThrows(IOException.class, () -> openStore(config()));
        assertTrue(corrupt.getMessage().contains("Incomplete Raft WAL checkpoint"), corrupt::getMessage);
        assertArrayEquals(incomplete, Files.readAllBytes(wal));
    }

    @Test
    void validatesLogicalIdsIndependentlyOfTcpEndpoints() {
        for (String invalid : List.of("", " node-a", "node a", "node/a", "节点-a", "example.org:9201", "n".repeat(RaftConstants.MAX_NODE_ID_BYTES + 1))) {
            assertThrows(IllegalArgumentException.class, () -> new RaftConfig(cluster, invalid, directory), invalid);
        }
        RaftConfig config = new RaftConfig(cluster, "Node-a", directory).localAddress(voters.get(NODE_1)).voters(Map.of(NODE_1, voters.get(NODE_2)));
        assertEquals("Node-a", config.nodeId());
        assertEquals(voters.get(NODE_1), config.voters().get(config.nodeId()));
        assertEquals(voters.get(NODE_2), config.voters().get(NODE_1));
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(cluster, NODE_2, directory).voter(NODE_1, voters.get(NODE_1)).build());
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(cluster, NODE_1, directory).localAddress(voters.get(NODE_1)).voter(NODE_2, voters.get(NODE_1)).build());
    }

    @Test
    void textualAddressIdsNormalizeAcrossMembersProtocolAndWal() throws IOException {
        String ipv4 = "10.0.0.12:9201";
        String ipv6 = "[2001:db8::12]:9201";
        String expanded = "[2001:0DB8:0:0:0:0:0:0012]:09201";
        String padded = "010.000.000.012:09201";
        InetSocketAddress firstEndpoint = voters.get(NODE_1);
        InetSocketAddress secondEndpoint = voters.get(NODE_2);
        RaftConfig config = new RaftConfig(cluster, expanded, directory).voter(padded, firstEndpoint).localAddress(secondEndpoint);
        assertEquals(ipv6, config.nodeId());
        assertEquals(Map.of(ipv4, firstEndpoint, ipv6, secondEndpoint), config.voters());
        for (var entry : Map.of(padded, ipv4, expanded, ipv6, "[::FFFF:0a00:000c]:9201", "[::ffff:10.0.0.12]:9201").entrySet()) {
            var vote = new RaftMessage(cluster, entry.getKey(), 9, 3, new RaftRequest4Vote(0, 0), null);
            assertEquals(entry.getValue(), RaftProtocolCodec.decode(wire(vote)).sender());
        }

        Map<String, InetSocketAddress> duplicates = Map.of(ipv6, secondEndpoint, expanded, firstEndpoint);
        assertThrows(IllegalArgumentException.class, () -> new RaftConfig(cluster, ipv6, directory).voters(duplicates));
        assertThrows(IllegalArgumentException.class, () -> new RaftTransportConfig(cluster, ipv6, duplicates, 100, 500, 50));
        assertThrows(IllegalArgumentException.class, () -> new RaftStorageIdentityRecord(cluster, ipv6, Set.of(ipv6, expanded)));
        assertDoesNotThrow(() -> new RaftTransportConfig(cluster, expanded, Map.of(padded, firstEndpoint, ipv6, secondEndpoint), 100, 500, 50));

        try (RaftStore store = openStore(config)) {
            store.saveTerm(7, padded);
            assertEquals(ipv4, store.votedFor());
        }
        var reopened = new RaftConfig(cluster, ipv6, directory).voters(config.voters());
        try (RaftStore store = openStore(reopened)) {
            assertEquals(7, store.term());
            assertEquals(ipv4, store.votedFor());
            store.saveTerm(8, expanded);
        }
        try (RaftStore store = openStore(reopened)) {
            assertEquals(8, store.term());
            assertEquals(ipv6, store.votedFor());
        }
    }

    @Test
    void rejectsMalformedAddressIds() {
        for (String invalid : List.of("10.0.0.256:9201", "10.0.0:9201", "0.0.0.0:9201", "10.0.0.12:0",
                "10.0.0.12:65536", "10.0.0.12:+9201", "2001:db8::12:9201", "[2001:db8::12]", "[2001:::12]:9201",
                "[::]:9201", "[10.0.0.12]:9201", "[fe80::1%eth0]:9201")) {
            assertThrows(IllegalArgumentException.class, () -> new RaftConfig(cluster, invalid, directory), invalid);
            var vote = new RaftMessage(cluster, invalid, 9, 3, new RaftRequest4Vote(0, 0), null);
            assertThrows(IOException.class, () -> wire(vote), invalid);
        }
    }

    private static byte[] frameWalRecord(byte[] payload) {
        CRC32C checksum = new CRC32C();
        checksum.update(payload);
        return ByteBuffer.allocate(12 + payload.length).putInt(payload.length).putInt(~payload.length).put(payload).putInt((int) checksum.getValue()).array();
    }

    @Test
    void protocolPreservesEmptyCommandAndInternalEntryAndBoundsFields() throws IOException {
        byte[] payload = payload(new RaftRequest4Append(0, 0, 2, List.of(new RaftLogEntryDTO(2, null), new RaftLogEntryDTO(3, new byte[0]))));
        RaftMessage envelope = RaftProtocolCodec.decode(payload);
        assertEquals(cluster, envelope.clusterId());
        assertEquals(9, envelope.id());
        RaftRequest4Append request = (RaftRequest4Append) envelope.request();
        assertEquals(2, request.lastIndex());
        assertNull(request.entries.get(0).command());
        assertArrayEquals(new byte[0], request.entries.get(1).command());
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(Arrays.copyOf(payload, payload.length + 1)));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(Arrays.copyOf(payload, payload.length - 1)));
        byte[] futureTerm = payload(new RaftRequest4Append(0, 0, 0, List.of(new RaftLogEntryDTO(4, new byte[0]))));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(futureTerm));
        byte[] inconsistentVote = payload(new RaftRequest4Vote(0, 1));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(inconsistentVote));
        byte[] malformedLength = payload(new RaftRequest4Append(0, 0, 0, List.of(new RaftLogEntryDTO(1, new byte[0]))));
        ByteBuffer.wrap(malformedLength).putInt(malformedLength.length - 4, RaftConstants.MAX_COMMAND + 1);
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(malformedLength));
        byte[] excessiveEntries = payload(new RaftRequest4Append(0, 0, 0, java.util.Collections.nCopies(RaftConstants.MAX_ENTRIES + 1, new RaftLogEntryDTO(1, null))));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(excessiveEntries));
        byte[] oversize = payload(new RaftRequest4Snapshot(1, 2, RaftConstants.MAX_SNAPSHOT + 1, 0, new byte[RaftConstants.SNAPSHOT_CHUNK]));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(oversize));
        byte[] shortMiddle = payload(new RaftRequest4Snapshot(1, 2, RaftConstants.SNAPSHOT_CHUNK + 4, 0, new byte[2]));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(shortMiddle));
        byte[] badReply = wire(new RaftMessage(cluster, NODE_2, 9, 3, null, new RaftReply(RaftRpcKind.VOTE, true, 1, 0)));
        assertThrows(IOException.class, () -> RaftProtocolCodec.decode(badReply));
    }

    private RaftConfig config() {
        return new RaftConfig(cluster, NODE_1, directory).voters(voters);
    }

    private byte[] payload(RaftRequest request) throws IOException {
        return wire(new RaftMessage(cluster, NODE_2, 9, 3, request, null));
    }

    private static byte[] wire(RaftMessage message) throws IOException {
        byte[] frame = RaftProtocolCodec.encode(message);
        assertEquals(frame.length - Integer.BYTES, ByteBuffer.wrap(frame).getInt());
        return Arrays.copyOfRange(frame, Integer.BYTES, frame.length);
    }
}
