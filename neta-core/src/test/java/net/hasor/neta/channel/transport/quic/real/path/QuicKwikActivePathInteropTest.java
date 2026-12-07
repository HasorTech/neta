/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.real.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.PathChallengeFrame;
import tech.kwik.core.frame.PathResponseFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.RetireConnectionIdFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
@Timeout(20)
class QuicKwikActivePathInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void activePathChallengeElicitsResponseAndNonProbingPacket(QuicVersion version, boolean server) throws Exception {
        checkPath(version, server, false, false);
    }

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V2,true,false", "V1,true,true", "V2,true,true", "V1,false,false", "V2,false,false", "V1,false,true", "V2,false,true" })
    void validatesPathAfterResponse(QuicVersion version, boolean server, boolean loseFirst) throws Exception {
        if (server) {
            checkPath(version, true, true, loseFirst);
        } else {
            KwikPeer.withServerMigration(() -> checkPath(version, false, true, loseFirst));
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,true", "V2,true", "V1,false", "V2,false" })
    void lostPathChallengeExpiresWithoutAnApplicationWrite(QuicVersion version, boolean server) throws Exception {
        var discarded = new AtomicInteger();
        var gate = new KwikApplicationReceiveGate(version, server ? Role.Server : Role.Client);
        try (var socket = new KwikFeedbackSocket(gate)) {
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
            }, config -> {
            }, ctx -> {
            }, socket, new KwikApplicationPacketTrace(gate), (channel, peer, trace) -> {
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var original = channel.getLocalAddr();
                gate.arm(peer, (packet, size) -> {
                    if (packet.getFrames().stream().noneMatch(PathChallengeFrame.class::isInstance))
                        return false;
                    discarded.incrementAndGet();
                    return true;
                });
                var validation = channel.migrate();
                var failure = assertThrows(ExecutionException.class, () -> validation.get(6, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure.getCause());
                assertTrue(discarded.get() >= 2);
                assertEquals(original, channel.getLocalAddr());
                channel.ping(3000).get(4, TimeUnit.SECONDS);
            });
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientKeepsOriginalSocketUntilValidationExpires(QuicVersion version) throws Exception {
        KwikPeer.withServerMigration(() -> {
            try (var socket = new KwikDeferredDatagramSocket(false)) {
                var trace = new Trace(socket, version, false);
                KwikStreamExchange.run(false, version, QuicChannelMode.STREAM, tp -> {
                }, config -> {
                }, ctx -> {
                }, socket, trace, (channel, peer, log) -> {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    var original = channel.getLocalAddr();
                    log.observePeer(peer);
                    log.originalClientAddress = original;
                    awaitSpareCid((ServerConnectionImpl) peer);
                    log.dropAllResponses = true;
                    socket.setDeferred(true);
                    long started = System.nanoTime();
                    var migration = channel.migrate();
                    var candidate = log.takeChallenge();
                    assertNotEquals(original, candidate.source);
                    assertEquals(original, channel.getLocalAddr());
                    var overlap = assertThrows(ExecutionException.class, () -> channel.migrate().get(1, TimeUnit.SECONDS));
                    assertTrue(overlap.getCause().getMessage().contains("already in progress"));
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    assertEquals(original, log.pingSources.poll(2, TimeUnit.SECONDS));
                    var failure = assertThrows(ExecutionException.class, () -> migration.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(TimeoutException.class, failure.getCause());
                    long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                    assertTrue(elapsed >= 3000 && elapsed < 4000, "validation took " + elapsed + " ms");
                    var retry = log.takeChallenge();
                    assertEquals(candidate.source, retry.source);
                    assertArrayEquals(candidate.cid, retry.cid);
                    assertFalse(Arrays.equals(candidate.token, retry.token));
                    assertArrayEquals(candidate.token, log.dropped.poll());
                    assertArrayEquals(retry.token, log.dropped.poll());
                    assertTrue(log.dropped.isEmpty());
                    assertTrue(log.challenges.isEmpty());
                    assertEquals(0, log.originalChallenges.get());
                    var ids = peer.getConnectionIdManager().getAllConnectionIds();
                    int sequence = ids.values().stream().filter(cid -> Arrays.equals(cid.getConnectionId(), candidate.cid)).findFirst().orElseThrow().getSequenceNumber();
                    log.awaitReceived(f -> f instanceof RetireConnectionIdFrame retirement && retirement.getSequenceNr() == sequence);
                    assertEquals(original, channel.getLocalAddr());
                    log.pingSources.clear();
                    channel.ping(2000).get(3, TimeUnit.SECONDS);
                    assertEquals(original, log.pingSources.poll(2, TimeUnit.SECONDS));
                });
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void clientRetiresOnlyCidsForAbandonedPaths(QuicVersion version) throws Exception {
        KwikPeer.withServerMigration(() -> {
            try (var socket = new KwikMigrationSocket(false)) {
                var trace = new Trace(socket, version, false);
                KwikStreamExchange.run(false, version, QuicChannelMode.STREAM, tp -> {
                }, config -> {
                }, ctx -> {
                }, socket, trace, (channel, peer, log) -> {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    log.observePeer(peer);
                    var kwikServer = (ServerConnectionImpl) peer;
                    socket.coordinateMigration(kwikServer, trace.validation);
                    log.history = new java.util.concurrent.ConcurrentLinkedQueue<>();
                    socket.setDeferred(true);
                    var validated = new ArrayList<Integer>();
                    int timedOut = 0;
                    while (validated.size() < 9) {
                        awaitSpareCid(kwikServer);
                        var original = channel.getLocalAddr();
                        log.originalClientAddress = original;
                        var completion = channel.migrate();
                        var challenge = log.takeChallenge();
                        var ids = peer.getConnectionIdManager().getAllConnectionIds();
                        int sequence = ids.values().stream().filter(cid -> Arrays.equals(cid.getConnectionId(), challenge.cid)).findFirst().orElseThrow().getSequenceNumber();
                        try {
                            completion.get(5, TimeUnit.SECONDS);
                        } catch (ExecutionException failure) {
                            if (!(failure.getCause() instanceof TimeoutException) || ++timedOut > 2)
                                throw failure;
                            assertEquals(original, channel.getLocalAddr());
                            channel.ping(3000).get(4, TimeUnit.SECONDS);
                            log.awaitRetirement(sequence);
                            log.challenges.clear();
                            continue;
                        }
                        assertNotEquals(original, channel.getLocalAddr());
                        assertEquals(channel.getLocalAddr(), challenge.source);
                        assertFalse(validated.contains(sequence));
                        validated.add(sequence);
                        // Kwik switches its ACK destination on the next non-probing packet after its own path validation.
                        trace.validation.await(challenge.source);
                        try {
                            channel.ping(3000).get(4, TimeUnit.SECONDS);
                        } catch (ExecutionException failure) {
                            throw new AssertionError("Validated CID sequence " + validated + "\n" + String.join("\n", log.history), failure);
                        }
                        assertFalse(log.retired.contains(sequence));
                        if (validated.size() >= 2)
                            assertFalse(log.retired.contains(validated.get(validated.size() - 2)));
                        log.challenges.clear();
                    }
                    for (int sequence : validated.subList(0, validated.size() - 2))
                        log.awaitRetirement(sequence);
                });
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void disabledMigrationValidatesOriginalSocket(QuicVersion version) throws Exception {
        try (var socket = new KwikDeferredDatagramSocket(false)) {
            KwikStreamExchange.run(false, version, QuicChannelMode.STREAM, tp -> tp.setDisableMigration(true), config -> {
            }, ctx -> {
            }, socket, new Trace(socket, version, false), (channel, peer, trace) -> {
                var original = channel.getLocalAddr();
                var remote = channel.getRemoteAddr();
                trace.observePeer(peer);
                assertTrue(channel.migrate().get(4, TimeUnit.SECONDS) >= 0);
                assertEquals(original, trace.takeChallenge().source);
                assertEquals(original, channel.getLocalAddr());
                assertEquals(remote, channel.getRemoteAddr());
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                assertEquals(original, trace.pingSources.poll(3, TimeUnit.SECONDS));
                assertTrue(trace.challenges.isEmpty());
            });
        }
    }

    private static void awaitSpareCid(ServerConnectionImpl peer) throws InterruptedException {
        var ids = peer.getConnectionIdManager();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!ids.unusedPeerConnectionIdAvailable() && System.nanoTime() < end)
            Thread.sleep(5);
        assertTrue(ids.unusedPeerConnectionIdAvailable(), "Kwik needs a spare CID to answer the candidate path");
    }

    private void checkPath(QuicVersion version, boolean server, boolean migrate, boolean loseFirst) throws Exception {
        try (var socket = new KwikMigrationSocket(false)) {
            var trace = new Trace(socket, version, server);
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
            }, config -> {
            }, KwikStreamExchange.echo(), socket, trace, (channel, peer, log) -> {
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var original = channel.getLocalAddr();
                log.observePeer(peer);
                socket.setDeferred(true);
                if (migrate) {
                    if (!server) {
                        socket.coordinateMigration((ServerConnectionImpl) peer, trace.validation);
                    }
                    if (!server) {
                        log.originalClientAddress = original;
                        awaitSpareCid((ServerConnectionImpl) peer);
                    }
                    log.dropNextResponse = loseFirst;
                    var validation = channel.migrate();
                    var first = log.takeChallenge();
                    if (loseFirst) {
                        assertArrayEquals(first.token, log.dropped.poll(3, TimeUnit.SECONDS));
                        assertFalse(validation.isDone());
                        var next = log.takeChallenge();
                        assertEquals(first.source, next.source);
                        assertFalse(Arrays.equals(first.token, next.token), "validation reused the lost response token");
                        assertArrayEquals(next.token, log.forwarded.poll(3, TimeUnit.SECONDS));
                    } else {
                        assertArrayEquals(first.token, log.forwarded.poll(3, TimeUnit.SECONDS));
                    }
                    assertTrue(validation.get(4, TimeUnit.SECONDS) >= 0);
                    if (!server)
                        assertNotEquals(original, channel.getLocalAddr());
                    assertEquals(channel.getLocalAddr(), first.source);
                    if (!server)
                        trace.validation.await(first.source);
                    log.pingSources.clear();
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    assertEquals(channel.getLocalAddr(), log.pingSources.poll(3, TimeUnit.SECONDS));
                }
                byte[] nonce = new byte[8];
                new SecureRandom().nextBytes(nonce);
                var challenge = new PathChallengeFrame(Version.of(version), nonce);
                log.sendAndAwaitAck(peer, challenge);
                assertEquals(1200, log.challengeWireSize);
                Probe response;
                do {
                    response = log.responses.poll(3, TimeUnit.SECONDS);
                    assertNotNull(response);
                } while (!Arrays.equals(nonce, response.token));
                assertEquals(1200, response.size);
                var stream = peer.createStream(true);
                byte[] payload = "path-checked\n".getBytes(StandardCharsets.US_ASCII);
                stream.getOutputStream().write(payload);
                stream.getOutputStream().flush();
                assertArrayEquals(payload, stream.getInputStream().readNBytes(payload.length));
                stream.getOutputStream().close();
                channel.ping(3000).get(4, TimeUnit.SECONDS);
            });
        }
    }

    private static final class Probe {
        final byte[]            token;
        final byte[]            cid;
        final InetSocketAddress source;
        final int               size;

        Probe(byte[] token, QuicPacket packet, DatagramPacket wire) {
            this.token = token;
            this.cid = packet.getDestinationConnectionId();
            this.source = (InetSocketAddress) wire.getSocketAddress();
            this.size = wire.getLength();
        }
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        private final KwikPathValidationTrace validation = new KwikPathValidationTrace();

        final KwikDeferredDatagramSocket             socket;
        final LinkedBlockingQueue<Probe>             challenges  = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Probe>             responses   = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<byte[]>            dropped     = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<byte[]>            forwarded   = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<InetSocketAddress> pingSources = new LinkedBlockingQueue<>();
        final Set<Integer>                           retired     = ConcurrentHashMap.newKeySet();

        void awaitRetirement(int sequence) throws Exception {
            awaitReceived(f -> f instanceof RetireConnectionIdFrame r && r.getSequenceNr() == sequence);
        }

        final    AtomicInteger           originalChallenges = new AtomicInteger();
        volatile SocketAddress           originalClientAddress;
        final    Set<String>             candidateTokens    = ConcurrentHashMap.newKeySet();
        volatile java.util.Queue<String> history;

        @Override
        public void info(String msg) {
            validation.info(msg);
            if (history != null)
                history.add("PATH " + msg);
        }

        volatile boolean dropAllResponses;
        volatile boolean dropNextResponse;
        volatile int     challengeWireSize;

        private final KwikApplicationReceiveGate gate;

        Trace(KwikDeferredDatagramSocket socket, QuicVersion version, boolean netaServer) {
            this(socket, new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client));
        }

        private Trace(KwikDeferredDatagramSocket socket, KwikApplicationReceiveGate gate) {
            super(gate);
            this.socket = socket;
            this.gate = gate;
            socket.configureReceiveGate(gate);
        }

        void observePeer(QuicConnectionImpl peer) {
            gate.armDatagrams(peer, this::observe);
        }

        Probe takeChallenge() throws InterruptedException {
            var probe = challenges.poll(3, TimeUnit.SECONDS);
            assertNotNull(probe);
            assertEquals(1200, probe.size);
            return probe;
        }

        private boolean observe(QuicPacket packet, DatagramPacket wire) {
            if (packet instanceof ShortHeaderPacket) {
                if (history != null)
                    history.add("FROM " + wire.getSocketAddress() + " " + packet);
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathChallengeFrame && wire.getSocketAddress().equals(originalClientAddress))
                        originalChallenges.incrementAndGet();
                    if (frame instanceof PathChallengeFrame challenge && !wire.getSocketAddress().equals(originalClientAddress)) {
                        candidateTokens.add(HexFormat.of().formatHex(challenge.getData()));
                        challenges.add(new Probe(challenge.getData(), packet, wire));
                    }
                    if (frame instanceof PathResponseFrame response)
                        responses.add(new Probe(response.getData(), packet, wire));
                    if (frame instanceof PingFrame)
                        pingSources.add((InetSocketAddress) wire.getSocketAddress());
                    if (frame instanceof RetireConnectionIdFrame r)
                        retired.add(r.getSequenceNr());
                }
            }
            return false;
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            if (datagram != null) {
                if (history != null)
                    history.add("TO " + datagram.getSocketAddress() + " " + packets);
                boolean discard = false;
                for (var packet : packets) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof PathChallengeFrame)
                            challengeWireSize = datagram.getLength();
                        if (frame instanceof PathResponseFrame response && candidateTokens.contains(HexFormat.of().formatHex(response.getData()))) {
                            if (dropAllResponses || dropNextResponse) {
                                discard = true;
                                dropNextResponse = false;
                                dropped.add(response.getData());
                            } else {
                                forwarded.add(response.getData());
                            }
                        }
                    }
                }
                try {
                    if (!discard)
                        socket.forward(datagram);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
            super.sent(time, packets);
        }
    }
}
