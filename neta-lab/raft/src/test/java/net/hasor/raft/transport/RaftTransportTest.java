/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.transport;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.transport.model.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RaftTransportTest {
    private static final String           CLUSTER = "transport";
    private static final String           A       = "node-a";
    private static final String           B       = "node-b";
    private static final String           C       = "node-c";
    private static final RaftRequest4Vote VOTE    = new RaftRequest4Vote(0, 0);

    @Test
    void reservesOneSlotPerPeerAndDeliversTheReplyTerm() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B, C);
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        try (var a = new RaftTestTransportEndpoint(config(A, peers, 5_000));//
             var b = new RaftTestTransportEndpoint(config(B, peers, 5_000));//
             var c = new RaftTestTransportEndpoint(config(C, peers, 5_000))) {
            a.start(this::grantVote);
            b.start(message -> {
                received.countDown();
                await(respond);
                return grantVote(message);
            });
            c.start(this::grantVote);

            try {
                var toB = a.trySend(B, 1, VOTE).orElseThrow();
                assertTrue(received.await(3, TimeUnit.SECONDS));
                assertTrue(a.trySend(B, 1, VOTE).isEmpty());

                var fromC = a.trySend(C, 1, VOTE).orElseThrow().get(3, TimeUnit.SECONDS);
                assertEquals(2, fromC.term());
                assertTrue(fromC.reply().accepted());
                assertFalse(toB.isDone());
                respond.countDown();
                assertEquals(2, toB.get(3, TimeUnit.SECONDS).term());
                assertTrue(a.trySend(B, 2, VOTE).orElseThrow().get(3, TimeUnit.SECONDS).reply().accepted());
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    void timesOutAndReconnectsAfterAReplyArrivesTooLate() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B);
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        try (var a = new RaftTestTransportEndpoint(config(A, peers, 1_000)); var b = new RaftTestTransportEndpoint(config(B, peers, 2_000))) {
            a.start(this::grantVote);
            b.start(message -> {
                if (requests.incrementAndGet() == 1) {
                    received.countDown();
                    await(respond);
                }
                return grantVote(message);
            });
            try {
                var pending = a.trySend(B, 1, VOTE).orElseThrow();
                assertTrue(received.await(3, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure(pending));
                assertTrue(a.trySend(B, 2, VOTE).isEmpty());
                respond.countDown();
                var reply = sendAfterBackoff(a, B, 2).get(3, TimeUnit.SECONDS);
                assertEquals(3, reply.term());
                assertEquals(2, requests.get());
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    void callerDrivesTimeoutChecksAndOwnsTheEventLoop() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B);
        CountDownLatch secondReceived = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        try (var a = new RaftTestTransportEndpoint(config(A, peers, 1_000), false); var b = new RaftTestTransportEndpoint(config(B, peers, 10_000))) {
            a.start(this::grantVote);
            b.start(message -> {
                if (message.term() == 2) {
                    secondReceived.countDown();
                    await(respond);
                }
                return grantVote(message);
            });
            try {
                var first = a.trySend(B, 1, VOTE).orElseThrow();
                assertEquals(2, first.get(3, TimeUnit.SECONDS).term());

                var second = a.trySend(B, 2, VOTE).orElseThrow();
                assertTrue(secondReceived.await(3, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> second.get(1_200, TimeUnit.MILLISECONDS));
                assertFalse(second.isDone());
                a.checkTimeouts();
                assertInstanceOf(TimeoutException.class, failure(second));
                assertEquals(2, first.get(3, TimeUnit.SECONDS).term());

                a.closeTransport();
                a.closeTransport();
                assertThrows(IllegalStateException.class, () -> a.trySend(B, 1, VOTE));
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    void reusedSlotIgnoresTheOldDeadlineAndConnectCallback() throws Exception {
        var callbacks = new LinkedBlockingQueue<Runnable>();
        var link = new RaftTransportLink(B, 1, 1, ignored -> new BasicFuture<>(), callbacks::offer);
        try {
            long timeout = TimeUnit.MILLISECONDS.toNanos(1);
            long firstDeadline = timeout;
            var first = link.send(1, RaftRpcKind.VOTE, new byte[0], 0);
            assertFalse(link.expireRequest(firstDeadline - 1));
            assertTrue(link.expireRequest(firstDeadline));
            assertInstanceOf(TimeoutException.class, failure(first));

            Runnable oldConnectCallback = callbacks.poll(3, TimeUnit.SECONDS);
            assertNotNull(oldConnectCallback);
            long retryAt = firstDeadline + timeout;
            assertFalse(link.available(retryAt - 1));
            assertTrue(link.available(retryAt));
            var second = link.send(2, RaftRpcKind.VOTE, new byte[0], retryAt);
            oldConnectCallback.run();
            assertFalse(link.expireRequest(firstDeadline));
            assertFalse(link.expireRequest(retryAt + timeout - 1));
            assertFalse(second.isDone());
            assertTrue(link.expireRequest(retryAt + timeout));
            assertInstanceOf(TimeoutException.class, failure(second));
        } finally {
            link.close();
        }
    }

    @Test
    void cachedIdentityProducesExactlyTheSameSixRpcFrames() throws IOException {
        String cluster = "transport-集群";
        String sender = "node-Snapshot.1";
        byte[] identity = RaftProtocolCodec.encodeIdentity(cluster, sender);
        var entry = new RaftLogEntryDTO(2, new byte[] { 42 });
        List<RaftMessage> frames = List.of(new RaftMessage(cluster, sender, 1, 2, new RaftRequest4Vote(0, 0), null), new RaftMessage(cluster, sender, 2, 2, new RaftRequest4Append(0, 0, 1, List.of(entry)), null), new RaftMessage(cluster, sender, 3, 2, new RaftRequest4Snapshot(1, 2, 1, 0, new byte[] { 7 }), null), new RaftMessage(cluster, sender, 1, 2, null, new RaftReply(RaftRpcKind.VOTE, true, 0, 0)), new RaftMessage(cluster, sender, 2, 2, null, new RaftReply(RaftRpcKind.APPEND, false, 1, 1)), new RaftMessage(cluster, sender, 3, 2, null, new RaftReply(RaftRpcKind.SNAPSHOT, true, 1, 0)));
        for (RaftMessage frame : frames) {
            assertArrayEquals(RaftProtocolCodec.encode(frame), RaftProtocolCodec.encode(frame, identity));
        }
    }

    @Test
    void duplicateReplyOnTheSameConnectionDoesNotCompleteTheNextRequest() throws Exception {
        try (var listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(3_000);
            Map<String, InetSocketAddress> peers = endpoints(A);
            peers.put(B, (InetSocketAddress) listener.getLocalSocketAddress());
            try (var a = new RaftTestTransportEndpoint(config(A, peers, 8_000))) {
                a.start(this::grantVote);
                var first = a.trySend(B, 1, VOTE).orElseThrow();
                try (Socket connection = listener.accept()) {
                    connection.setSoTimeout(3_000);
                    RaftMessage firstRequest = readFrame(connection.getInputStream());
                    byte[] firstReply = voteReplyFrame(firstRequest, 2);
                    connection.getOutputStream().write(firstReply);
                    assertEquals(2, first.get(3, TimeUnit.SECONDS).term());

                    var second = a.trySend(B, 2, VOTE).orElseThrow();
                    RaftMessage secondRequest = readFrame(connection.getInputStream());
                    assertTrue(secondRequest.id() > firstRequest.id());
                    connection.getOutputStream().write(firstReply);
                    connection.getOutputStream().write(voteReplyFrame(secondRequest, 3));
                    assertEquals(3, second.get(3, TimeUnit.SECONDS).term());
                }
            }
        }
    }

    @Test
    void replacedInboundConnectionCannotReclaimPeerOrRemoveItsReplacement() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B);
        var delivered = new ConcurrentLinkedQueue<Long>();
        CountDownLatch loopBlocked = new CountDownLatch(1);
        CountDownLatch resumeLoop = new CountDownLatch(1);
        try (var transport = new RaftTestTransportEndpoint(config(A, peers, 5_000))) {
            transport.start(message -> {
                delivered.add(message.id());
                return grantVote(message);
            });
            try (Socket old = new Socket(); Socket replacement = new Socket()) {
                old.connect(peers.get(A), 3_000);
                old.setSoTimeout(3_000);
                writeInboundVote(old, 1);
                assertEquals(1, readFrame(old.getInputStream()).id());

                replacement.connect(peers.get(A), 3_000);
                replacement.setSoTimeout(3_000);
                transport.execute(() -> {
                    loopBlocked.countDown();
                    await(resumeLoop);
                });
                try {
                    assertTrue(loopBlocked.await(3, TimeUnit.SECONDS));
                    var submissions = transport.observeSubmissions();

                    // Queue the takeover first, then a request already read from the old socket.
                    writeInboundVote(replacement, 2);
                    assertTrue(submissions.tryAcquire(3, TimeUnit.SECONDS));
                    writeInboundVote(old, 3);
                    assertTrue(submissions.tryAcquire(3, TimeUnit.SECONDS));
                    resumeLoop.countDown();

                    assertEquals(2, readFrame(replacement.getInputStream()).id());
                    assertEquals(-1, old.getInputStream().read());

                    // Wait for old connection cleanup to be queued before sending again.
                    assertTrue(submissions.tryAcquire(3, TimeUnit.SECONDS));
                    writeInboundVote(replacement, 4);
                    assertEquals(4, readFrame(replacement.getInputStream()).id());
                    assertEquals(List.of(1L, 2L, 4L), List.copyOf(delivered));
                } finally {
                    resumeLoop.countDown();
                }
            }
        }
    }

    private void writeInboundVote(Socket socket, long id) throws IOException {
        byte[] frame = RaftProtocolCodec.encode(new RaftMessage(CLUSTER, B, id, 1, VOTE, null));
        socket.getOutputStream().write(frame);
    }

    @Test
    void reportsPeerDisconnectAndLocalCloseToPendingCallers() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B, C);
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        try (var a = new RaftTestTransportEndpoint(config(A, peers, 5_000)); var b = new RaftTestTransportEndpoint(config(B, peers, 5_000)); var c = new RaftTestTransportEndpoint(config(C, peers, 5_000))) {
            a.start(this::grantVote);
            b.start(message -> null);
            c.start(message -> {
                received.countDown();
                await(respond);
                return grantVote(message);
            });
            try {
                var disconnected = a.trySend(B, 1, VOTE).orElseThrow();
                assertInstanceOf(IOException.class, failure(disconnected));
                var pending = a.trySend(C, 1, VOTE).orElseThrow();
                assertTrue(received.await(3, TimeUnit.SECONDS));
                a.closeTransport();
                a.closeTransport();
                assertInstanceOf(IOException.class, failure(pending));
                assertThrows(IllegalStateException.class, () -> a.trySend(C, 1, VOTE));
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    void rejectsBadConfigurationAndRecoversFromBindAndConnectFailures() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B);
        assertThrows(IllegalArgumentException.class, () -> config(C, peers, 1_000));
        assertThrows(IllegalArgumentException.class, () -> config(A, peers, 0));
        var configA = config(A, peers, 1_000);
        var configB = config(B, peers, 1_000);
        InetSocketAddress offlineAddress = peers.get(B);
        peers.clear();

        try (var a = new RaftTestTransportEndpoint(configA); var duplicate = new RaftTestTransportEndpoint(configA)) {
            assertThrows(IllegalStateException.class, () -> a.trySend(B, 1, VOTE));
            a.start(this::grantVote);
            assertThrows(IllegalStateException.class, () -> a.start(this::grantVote));
            assertThrows(IllegalArgumentException.class, () -> a.trySend(C, 1, VOTE));
            assertThrows(IOException.class, () -> duplicate.start(this::grantVote));
            duplicate.closeTransport();

            // Keep B unavailable without letting a parallel test accept its vote.
            try (var offline = new Socket()) {
                offline.bind(offlineAddress);
                assertInstanceOf(IOException.class, failure(a.trySend(B, 1, VOTE).orElseThrow()));
            }
            try (var b = new RaftTestTransportEndpoint(configB)) {
                b.start(this::grantVote);
                assertTrue(sendAfterBackoff(a, B, 2).get(3, TimeUnit.SECONDS).reply().accepted());
            }
        }
        try (var restarted = new RaftTestTransportEndpoint(configA)) {
            restarted.start(this::grantVote);
        }
    }

    @Test
    void sendsImmutableAppendEntriesAndSnapshotDataOverTcp() throws Exception {
        Map<String, InetSocketAddress> peers = endpoints(A, B);
        byte[] command = { 42 };
        byte[] chunk = { 7, 8 };
        List<RaftLogEntryDTO> entries = new ArrayList<>(List.of(new RaftLogEntryDTO(1, command)));
        var append = new RaftRequest4Append(0, 0, 1, entries);
        var snapshot = new RaftRequest4Snapshot(1, 1, chunk.length, 0, chunk);
        command[0] = 0;
        chunk[0] = 0;
        entries.clear();
        append.entries.get(0).command()[0] = 0;
        snapshot.chunk()[0] = 0;

        var receivedCommand = new BasicFuture<byte[]>();
        var receivedChunk = new BasicFuture<byte[]>();
        try (var a = new RaftTestTransportEndpoint(config(A, peers, 3_000)); var b = new RaftTestTransportEndpoint(config(B, peers, 3_000))) {
            a.start(this::grantVote);
            b.start(message -> {
                if (message.request() instanceof RaftRequest4Append received) {
                    receivedCommand.completed(received.entries.get(0).command());
                    return reply(message, received.lastIndex());
                }
                var received = (RaftRequest4Snapshot) message.request();
                receivedChunk.completed(received.chunk());
                return reply(message, received.endOffset());
            });
            assertEquals(1, a.trySend(B, 1, append).orElseThrow().get(3, TimeUnit.SECONDS).reply().position());
            assertEquals(2, a.trySend(B, 1, snapshot).orElseThrow().get(3, TimeUnit.SECONDS).reply().position());
            assertArrayEquals(new byte[] { 42 }, receivedCommand.get(3, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 7, 8 }, receivedChunk.get(3, TimeUnit.SECONDS));
        }
    }

    private RaftMessage readFrame(InputStream input) throws IOException {
        byte[] header = input.readNBytes(Integer.BYTES);
        assertEquals(Integer.BYTES, header.length);
        int length = ByteBuffer.wrap(header).getInt();
        assertTrue(length > 0 && length <= RaftConstants.MAX_FRAME);
        byte[] payload = input.readNBytes(length);
        assertEquals(length, payload.length);
        return RaftProtocolCodec.decode(payload);
    }

    private byte[] voteReplyFrame(RaftMessage request, long term) throws IOException {
        RaftReply reply = new RaftReply(request.request().kind, true, 0, 0);
        return RaftProtocolCodec.encode(new RaftMessage(CLUSTER, B, request.id(), term, null, reply));
    }

    private RaftRpcResponseDTO grantVote(RaftMessage request) {
        return reply(request, 0);
    }

    private RaftRpcResponseDTO reply(RaftMessage request, long position) {
        return new RaftRpcResponseDTO(request.term() + 1, new RaftReply(request.request().kind, true, position, 0));
    }

    private RaftTransportConfig config(String node, Map<String, InetSocketAddress> peers, int rpcTimeout) {
        return new RaftTransportConfig(CLUSTER, node, peers, rpcTimeout, 10_000, 300);
    }

    private Map<String, InetSocketAddress> endpoints(String... ids) throws IOException {
        List<ServerSocket> reservations = new ArrayList<>();
        Map<String, InetSocketAddress> peers = new HashMap<>();
        try {
            for (String id : ids) {
                ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                reservations.add(socket);
                peers.put(id, (InetSocketAddress) socket.getLocalSocketAddress());
            }
            return peers;
        } finally {
            for (ServerSocket socket : reservations) {
                socket.close();
            }
        }
    }

    private Throwable failure(Future<RaftRpcResponseDTO> pending) {
        return assertThrows(ExecutionException.class, () -> pending.get(4, TimeUnit.SECONDS)).getCause();
    }

    private Future<RaftRpcResponseDTO> sendAfterBackoff(RaftTestTransportEndpoint transport, String peer, long term) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        do {
            var sent = transport.trySend(peer, term, VOTE);
            if (sent.isPresent()) {
                return sent.orElseThrow();
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Peer never became available: " + peer);
    }

    private void await(CountDownLatch latch) {
        try {
            if (!latch.await(8, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Test did not release handler");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(failure);
        }
    }
}
