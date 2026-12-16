/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.cid.ConnectionIdInfo;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.TransportParameters.PreferredAddress;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ApplicationProtocolConnectionFactory;
import tech.kwik.core.server.impl.KwikFixtureServer;
import tech.kwik.core.server.impl.ServerConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(65)
class QuicKwikPreferredPmtuInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,127.0.0.1", "V2,127.0.0.1", "V1,127.0.0.2", "V2,127.0.0.2" })
    void preferredAddressRequiresNewPathMtuProbe(QuicVersion version, String host) throws Exception {
        withPreferredPeer(version, host, context -> {
        }, (channel, relay, trace) -> {
            var original = relay.original;
            var preferred = relay.preferred;
            var datagram = channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
            var initial = datagram.sendData(ByteBuf.wrap(new byte[1210]));
            if (!QuicPathTestSupport.verifyFragmentationOption(channel)) {
                assertThrows(ExecutionException.class, () -> initial.get(5, TimeUnit.SECONDS));
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                return;
            }
            trace.confirmed.get(8, TimeUnit.SECONDS);
            initial.get(5, TimeUnit.SECONDS);
            trace.assertLargeDatagram();
            assertEquals(original.getLocalSocketAddress(), channel.getRemoteAddr());

            int beforeMigration = relay.originalLarge.get();
            assertTrue(beforeMigration > 0);
            trace.nextPath();
            trace.reverseChallenge = true;
            relay.releasePreferred.complete(null);
            awaitRemote(channel, preferred.getLocalSocketAddress(), 5);
            relay.holdResponses = true;
            try {
                var next = datagram.sendData(ByteBuf.wrap(new byte[1210]));
                trace.probeReceived.get(8, TimeUnit.SECONDS);
                assertFalse(next.isDone());
                assertTrue(trace.large.isEmpty());
                Thread.sleep(200);
                assertFalse(next.isDone());
                assertTrue(trace.large.isEmpty());
                relay.releaseResponses();
                trace.confirmed.get(5, TimeUnit.SECONDS);
                next.get(5, TimeUnit.SECONDS);
                trace.assertLargeDatagram();
                assertEquals(beforeMigration, relay.originalLarge.get());
                assertTrue(relay.preferredLarge.get() > 0);
            } finally {
                relay.releaseResponses();
            }
            channel.ping(3000).get(4, TimeUnit.SECONDS);

            if (!"127.0.0.1".equals(host)) {
                trace.nextPath();
                relay.blackholePreferred = true;
                datagram.sendData(ByteBuf.wrap(new byte[1210])).get(3, TimeUnit.SECONDS);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!original.getLocalSocketAddress().equals(channel.getRemoteAddr()) && System.nanoTime() < deadline) {
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    Thread.sleep(100);
                }
                awaitRemote(channel, original.getLocalSocketAddress(), 5);
                assertEquals(3, relay.baseDrops.size());
                datagram.sendData(ByteBuf.wrap(new byte[1210])).get(5, TimeUnit.SECONDS);
                trace.confirmed.get(5, TimeUnit.SECONDS);
                trace.assertLargeDatagram();
                assertTrue(relay.originalLarge.get() > beforeMigration);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
            }
        });
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void respondsOnPreferredPathWhenActivePathQueueIsBlocked(QuicVersion version) throws Exception {
        var echo = new CompletableFuture<String>();
        withPreferredPeer(version, "127.0.0.1", context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder(new LineBasedFrameHandler());
                context.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String data) {
                        echo.complete(data);
                    }
                });
            }
        }, (channel, relay, trace) -> {
            var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            stream.sendData("before-probe\n").get(3, TimeUnit.SECONDS);
            assertEquals("before-probe", echo.get(3, TimeUnit.SECONDS));
            assertEquals(1200, relay.firstPreferredPacket.get(2, TimeUnit.SECONDS));
            relay.preferredOnly = true;
            QuicPathTestSupport.blockActivePathWithQueuedChallenge(channel);
            byte[] challenge = new byte[8];
            new SecureRandom().nextBytes(challenge);
            trace.expectedResponse = challenge;
            relay.discardFirstPreferred = true;
            relay.sendFrom = relay.preferred;
            relay.releasePreferred.complete(null);
            trace.peer.send(new PathChallengeFrame(Version.of(version), challenge), ignored -> {
            }, true);
            assertArrayEquals(challenge, trace.pathResponse.get(2, TimeUnit.SECONDS));
            assertTrue(relay.preferredTrafficAfterRelease.get() > 0);
            assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
        });
    }

    @ParameterizedTest
    @ResourceLock("quic-loopback-route")
    @CsvSource({ "V1,false,127.0.0.1", "V2,false,127.0.0.1", "V1,true,127.0.0.1", "V2,true,127.0.0.1", "V1,false,::1", "V2,false,::1", "V1,true,::1", "V2,true,::1" })
    void clientLocalMigrationValidatesOriginalAndPreferredInParallel(QuicVersion version, boolean holdPreferred, String host) throws Exception {
        String parent = System.getenv("NETA_QUIC_ROUTE_MIGRATION_PARENT_NAMESPACE");
        boolean changeRoute = parent != null && host.equals("127.0.0.1");
        boolean unreachable = changeRoute && !holdPreferred && "true".equals(System.getenv("NETA_QUIC_ROUTE_MIGRATION_LOSE_ORIGINAL"));
        if (changeRoute)
            assertNotEquals(parent, Files.readSymbolicLink(Path.of("/proc/self/ns/net")).toString());
        String preferredHost = unreachable ? "127.0.0.2" : host;
        withPreferredPeer(version, host, preferredHost, PreferredCase.PARALLEL, ctx -> {
        }, (channel, relay, trace) -> {
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            assertEquals(1200, relay.firstPreferredPacket.get(3, TimeUnit.SECONDS));
            trace.spareCidsAcknowledged.get(3, TimeUnit.SECONDS);
            var originalLocal = (InetSocketAddress) channel.getLocalAddr();
            assertEquals(relay.original.getLocalAddress(), originalLocal.getAddress());
            var originalProbes = new LinkedBlockingQueue<QuicPacket>();
            var preferredProbes = new LinkedBlockingQueue<QuicPacket>();
            KwikFixtureServer.filterReceived(trace.peer, packet -> {
                if (packet.getFrames().stream().noneMatch(PathChallengeFrame.class::isInstance))
                    return false;
                (relay.preferredCandidates.containsKey(HexFormat.of().formatHex(packet.getDestinationConnectionId())) ? preferredProbes : originalProbes).add(packet);
                return true;
            });
            relay.cidLength = trace.preferredCid.length;
            relay.oldClient = originalLocal;
            relay.releasePreferred.complete(null);
            if (changeRoute) {
                if (unreachable)
                    updateLoopbackRoute("unreachable", "127.0.0.1/32", "table", "local");
                else
                    replaceLoopbackSource("127.0.0.2");
            }
            try {
                var migration = channel.migrate();
                var preferred = preferredProbes.poll(3, TimeUnit.SECONDS);
                assertNotNull(preferred, () -> "candidate routes " + relay.originalCandidates + " and " + relay.preferredCandidates);
                byte[] preferredToken = challengeToken(preferred, preferred.getDestinationConnectionId());
                var newLocal = (InetSocketAddress) relay.preferredCandidates.get(HexFormat.of().formatHex(preferred.getDestinationConnectionId()));
                assertNotNull(newLocal);
                assertNotEquals(originalLocal.getPort(), newLocal.getPort());
                assertEquals(InetAddress.getByName(changeRoute ? "127.0.0.2" : host), newLocal.getAddress());
                relay.pinClient(newLocal);
                if (unreachable) {
                    assertTrue(relay.originalCandidates.isEmpty());
                } else {
                    var original = originalProbes.poll(3, TimeUnit.SECONDS);
                    assertNotNull(original);
                    byte[] cid = original.getDestinationConnectionId();
                    assertFalse(Arrays.equals(cid, preferred.getDestinationConnectionId()));
                    assertEquals(newLocal, relay.originalCandidates.get(HexFormat.of().formatHex(cid)));
                    trace.sendFrom(relay, relay.original, new PathResponseFrame(Version.of(version), challengeToken(original, cid)));
                }
                assertFalse(migration.isDone());
                assertEquals(originalLocal, channel.getLocalAddr());
                assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
                if (!holdPreferred)
                    trace.sendFrom(relay, relay.preferred, new PathResponseFrame(Version.of(version), preferredToken));
                assertTrue(migration.get(6, TimeUnit.SECONDS) >= 0);
                var selected = holdPreferred ? relay.original : relay.preferred;
                relay.originalOnly = holdPreferred;
                relay.preferredOnly = !holdPreferred;
                relay.sendFrom = selected;
                assertEquals(selected.getLocalSocketAddress(), channel.getRemoteAddr());
                assertEquals(newLocal, channel.getLocalAddr());
                channel.ping(3000).get(4, TimeUnit.SECONDS);
            } finally {
                if (changeRoute)
                    replaceLoopbackSource("127.0.0.1");
            }
        });
    }

    private static void replaceLoopbackSource(String source) throws Exception {
        updateLoopbackRoute("local", "127.0.0.1", "dev", "lo", "src", source, "table", "local");
    }

    private static void updateLoopbackRoute(String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of("ip", "route", "replace"));
        command.addAll(List.of(arguments));
        Process route = new ProcessBuilder(command).redirectErrorStream(true).start();
        try {
            assertTrue(route.waitFor(3, TimeUnit.SECONDS), "ip route did not finish");
            assertEquals(0, route.exitValue(), route.inputReader().readLine());
        } finally {
            route.destroyForcibly();
        }
    }

    enum PreferredCase {
        VALID,
        LOST,
        ACK_ONLY,
        CROSS_PORT,
        UNKNOWN_PORT,
        OLD_PORT,
        SHORT,
        LATE,
        EXTENDED,
        DISABLED,
        TWO_CIDS,
        UNREACHABLE,
        PARALLEL
    }

    @ParameterizedTest
    @CsvSource({ "V1,VALID", "V2,VALID", "V1,LOST", "V2,LOST", "V1,ACK_ONLY", "V2,ACK_ONLY", "V1,CROSS_PORT", "V2,CROSS_PORT", "V1,UNKNOWN_PORT", "V2,UNKNOWN_PORT", "V1,UNREACHABLE", "V2,UNREACHABLE", "V1,EXTENDED", "V2,EXTENDED", "V1,DISABLED", "V2,DISABLED", "V1,TWO_CIDS", "V2,TWO_CIDS", "V1,OLD_PORT", "V2,OLD_PORT", "V1,SHORT", "V2,SHORT", "V1,LATE", "V2,LATE" })
    void selectsOnlyValidatedPreferredPort(QuicVersion version, PreferredCase scenario) throws Exception {
        var echoes = new LinkedBlockingQueue<String>();
        withPreferredPeer(version, "127.0.0.1", scenario, ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(PlayLoad::isSuccess, event -> echoes.add((String) event.getData()));
            }
        }, (channel, relay, trace) -> {
            var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            stream.sendData("original\n").get(3, TimeUnit.SECONDS);
            assertEquals("original", echoes.poll(3, TimeUnit.SECONDS));
            assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
            assertEquals(1200, relay.firstPreferredPacket.get(3, TimeUnit.SECONDS));
            if (scenario == PreferredCase.UNREACHABLE) {
                relay.originalOnly = true;
                relay.releasePreferred.complete(null);
                stream.sendData("unvalidated\n").get(3, TimeUnit.SECONDS);
                assertEquals("unvalidated", echoes.poll(3, TimeUnit.SECONDS));
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
                return;
            }
            var challenges = new LinkedBlockingQueue<QuicPacket>();
            var acks = new CopyOnWriteArrayList<AckFrame>();
            KwikFixtureServer.filterReceived(trace.peer, packet -> {
                for (var f : packet.getFrames()) {
                    if (f instanceof AckFrame ack)
                        acks.add(ack);
                    if (f instanceof PathChallengeFrame) {
                        challenges.add(packet);
                        return true;
                    }
                }
                return false;
            });
            if (scenario == PreferredCase.SHORT)
                QuicPathTestSupport.simulateShortPreferredChallenge(channel);
            relay.releasePreferred.complete(null);
            var first = challenges.poll(3, TimeUnit.SECONDS);
            byte[] token = challengeToken(first, trace.preferredCid);
            var originalLocal = channel.getLocalAddr();
            var cids = trace.peer.getConnectionIdManager();
            byte[] originalClientCid = cids.getPeerConnectionId((InetSocketAddress) relay.bridge.getLocalSocketAddress());
            trace.preferredClientCid = cids.nextPeerId();
            assertNotNull(trace.preferredClientCid, "client offered no spare CID");
            assertFalse(Arrays.equals(originalClientCid, trace.preferredClientCid));
            if (scenario == PreferredCase.EXTENDED)
                Thread.sleep(3600);
            if (scenario == PreferredCase.LATE)
                Thread.sleep(3800);
            if (scenario == PreferredCase.LOST) {
                trace.sendFrom(relay, null, new PathResponseFrame(Version.of(version), token));
                var retry = challenges.poll(3, TimeUnit.SECONDS);
                byte[] fresh = challengeToken(retry, trace.preferredCid);
                assertFalse(Arrays.equals(token, fresh));
                token = fresh;
            }
            if (scenario == PreferredCase.ACK_ONLY) {
                checkAckWithoutResponse(channel, relay, trace, first);
            }
            var wire = Version.of(version);
            var path = scenario == PreferredCase.CROSS_PORT ? relay.original : relay.preferred;
            var reverse = new byte[8];
            new SecureRandom().nextBytes(reverse);
            trace.expectedResponse = reverse;
            if (scenario == PreferredCase.UNKNOWN_PORT) {
                checkUnknownPort(channel, relay, trace, wire, token, reverse, acks);
            }
            var reply = scenario == PreferredCase.CROSS_PORT ? new PathResponseFrame(wire, token) : response(wire, token, reverse);
            trace.sendFrom(relay, path, reply);
            if (scenario == PreferredCase.SHORT) {
                var retryToken = challengeToken(challenges.poll(3, TimeUnit.SECONDS), trace.preferredCid);
                assertFalse(Arrays.equals(token, retryToken));
                trace.sendFrom(relay, path, new PathResponseFrame(wire, retryToken));
            }
            boolean late = scenario == PreferredCase.LATE;
            if (late) {
                relay.originalOnly = true;
                relay.sendFrom = relay.original;
            } else {
                awaitRemote(channel, relay.preferred.getLocalSocketAddress(), 3);
                relay.preferredOnly = true;
                relay.sendFrom = relay.preferred;
            }
            stream.sendData("after-validation\n").get(3, TimeUnit.SECONDS);
            assertEquals("after-validation", echoes.poll(3, TimeUnit.SECONDS));
            channel.ping(3000).get(4, TimeUnit.SECONDS);
            if (!late && scenario != PreferredCase.CROSS_PORT)
                assertArrayEquals(reverse, trace.pathResponse.get(3, TimeUnit.SECONDS));
            else
                assertFalse(trace.pathResponse.isDone());
            assertEquals((late ? relay.original : relay.preferred).getLocalSocketAddress(), channel.getRemoteAddr());
            if (scenario == PreferredCase.DISABLED || scenario == PreferredCase.TWO_CIDS) {
                checkPreferredRevalidation(channel, relay, trace, challenges, originalLocal, scenario, wire, stream, echoes);
            }
            if (scenario == PreferredCase.OLD_PORT) {
                checkRetiredPort(channel, relay, trace, acks, stream);
            }
        });
    }

    private static void checkAckWithoutResponse(QuicChannel channel, PathRelay relay, ProbeTrace trace, QuicPacket first) throws Exception {
        assertEquals(10_800, QuicPathTestSupport.preferredProbeSendAllowance(channel));
        trace.sendFrom(relay, relay.original, new AckFrame(first.getPacketNumber()));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (QuicPathTestSupport.preferredProbeSendAllowance(channel) == 10_800 && System.nanoTime() < deadline)
            Thread.sleep(5);
        assertEquals(12_000, QuicPathTestSupport.preferredProbeSendAllowance(channel));
        assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
    }

    private static void checkUnknownPort(QuicChannel channel, PathRelay relay, ProbeTrace trace, Version wire, byte[] token, byte[] reverse, List<AckFrame> acks) throws Exception {
        try (var other = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            long number = trace.sendFrom(relay, other, response(wire, token, reverse));
            relay.sendFrom = relay.original;
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(relay.original.getLocalSocketAddress(), channel.getRemoteAddr());
            assertFalse(acknowledged(acks, number));
        }
    }

    private static void checkPreferredRevalidation(QuicChannel channel, PathRelay relay, ProbeTrace trace, LinkedBlockingQueue<QuicPacket> challenges, SocketAddress originalLocal, PreferredCase scenario, Version wire, QuicStreamChannel stream, LinkedBlockingQueue<String> echoes) throws Exception {
        relay.trackPreferredSource = true;
        var migration = channel.migrate();
        var candidate = challenges.poll(3, TimeUnit.SECONDS);
        assertNotNull(candidate);
        assertEquals(1200, candidate.getSize());
        var next = candidate.getFrames().stream().filter(PathChallengeFrame.class::isInstance).map(PathChallengeFrame.class::cast).findFirst().orElseThrow();
        if (scenario == PreferredCase.TWO_CIDS) {
            assertArrayEquals(trace.preferredCid, candidate.getDestinationConnectionId());
            assertEquals(2, trace.peer.getConnectionIdManager().getActiveConnectionIds().size());
        }
        SocketAddress probeSource = relay.preferredSources.poll(2, TimeUnit.SECONDS);
        while (scenario == PreferredCase.DISABLED && originalLocal.equals(probeSource)) {
            probeSource = relay.preferredSources.poll(2, TimeUnit.SECONDS);
        }
        assertNotNull(probeSource);
        relay.pinClient(probeSource);
        trace.sendFrom(relay, relay.preferred, new PathResponseFrame(wire, next.getData()));
        assertTrue(migration.get(4, TimeUnit.SECONDS) >= 0);
        if (scenario == PreferredCase.DISABLED) {
            assertNotEquals(originalLocal, channel.getLocalAddr());
            assertEquals(channel.getLocalAddr(), probeSource);
        }
        stream.sendData("migrated\n").get(3, TimeUnit.SECONDS);
        assertEquals("migrated", echoes.poll(3, TimeUnit.SECONDS));
        assertEquals(relay.preferred.getLocalSocketAddress(), channel.getRemoteAddr());
    }

    private static void checkRetiredPort(QuicChannel channel, PathRelay relay, ProbeTrace trace, List<AckFrame> acks, QuicStreamChannel stream) throws Exception {
        long old = trace.sendFrom(relay, relay.original, new PingFrame());
        long active = trace.sendFrom(relay, relay.preferred, new PingFrame());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!acknowledged(acks, active) && System.nanoTime() < deadline)
            Thread.sleep(5);
        assertTrue(acknowledged(acks, active));
        assertFalse(acknowledged(acks, old));
        stream.shutdownOutput().get(3, TimeUnit.SECONDS);
        trace.streamFinished.get(3, TimeUnit.SECONDS);
        channel.closeWithError(0, "complete").get(3, TimeUnit.SECONDS);
        QuicPathTestSupport.assertRetiredPathsReleased(channel);
    }

    private static byte[] challengeToken(QuicPacket packet, byte[] cid) {
        assertNotNull(packet);
        assertEquals(1200, packet.getSize());
        assertArrayEquals(cid, packet.getDestinationConnectionId());
        assertTrue(packet.getFrames().stream().allMatch(f -> f instanceof PathChallengeFrame || f instanceof Padding));
        return packet.getFrames().stream().filter(PathChallengeFrame.class::isInstance).map(PathChallengeFrame.class::cast).findFirst().orElseThrow().getData();
    }

    private static boolean acknowledged(List<AckFrame> acks, long number) {
        return acks.stream().anyMatch(ack -> ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number)));
    }

    private static PathResponseFrame response(Version version, byte[] token, byte[] reverse) {
        var challenge = new PathChallengeFrame(version, reverse);
        return new PathResponseFrame(version, token) {
            @Override
            public int getFrameLength() {
                return super.getFrameLength() + challenge.getFrameLength();
            }

            @Override
            public void serialize(ByteBuffer buffer) {
                super.serialize(buffer);
                challenge.serialize(buffer);
            }
        };
    }

    @FunctionalInterface
    private interface PreferredExchange {
        void verify(QuicChannel channel, PathRelay relay, ProbeTrace trace) throws Exception;
    }

    private static void withPreferredPeer(QuicVersion version, String host, ProtoInitializer initializer, PreferredExchange exchange) throws Exception {
        withPreferredPeer(version, host, null, initializer, exchange);
    }

    private static void withPreferredPeer(QuicVersion version, String host, PreferredCase scenario, ProtoInitializer initializer, PreferredExchange exchange) throws Exception {
        withPreferredPeer(version, "127.0.0.1", host, scenario, initializer, exchange);
    }

    private static void withPreferredPeer(QuicVersion version, String originalHost, String host, PreferredCase scenario, ProtoInitializer initializer, PreferredExchange exchange) throws Exception {
        var manager = new NetManager();
        String backend = scenario == PreferredCase.PARALLEL && !originalHost.equals(host) ? "127.0.0.3" : "127.0.0.1";
        try (var peerSocket = new PreferredPeerSocket(backend); var original = new DatagramSocket(new InetSocketAddress(originalHost, 0)); var preferred = new DatagramSocket(new InetSocketAddress(host, originalHost.equals(host) ? 0 : original.getLocalPort())); var bridgeSocket = new DatagramSocket(new InetSocketAddress(backend, 0))) {
            var trace = new ProbeTrace(version, peerSocket);
            if (scenario != PreferredCase.PARALLEL)
                trace.spareCidsAcknowledged.complete(null);
            var relay = new PathRelay(original, preferred, bridgeSocket, peerSocket.getLocalSocketAddress());
            var preferredCid = new CompletableFuture<ConnectionIdInfo>();
            try (relay; var server = KwikTransportPeer.open(peerSocket, version, (handler, parameters) -> {
                var connection = (ServerConnectionImpl) handler;
                var cid = KwikPreferredCid.reserve(connection.getConnectionIdManager());
                var address = new PreferredAddress();
                if (preferred.getLocalAddress() instanceof Inet6Address) {
                    address.setIp6(preferred.getLocalAddress());
                    address.setIp6Port(preferred.getLocalPort());
                } else {
                    address.setIp4(preferred.getLocalAddress());
                    address.setIp4Port(preferred.getLocalPort());
                }
                address.setConnectionId(ByteBuffer.wrap(cid.getConnectionId()), cid.getConnectionId().length);
                byte[] resetToken = new byte[16];
                new SecureRandom().nextBytes(resetToken);
                address.setStatelessResetToken(ByteBuffer.wrap(resetToken), resetToken.length);
                if (scenario == PreferredCase.EXTENDED)
                    parameters.setMaxAckDelay(500);
                if (scenario == PreferredCase.PARALLEL)
                    parameters.setDisableMigration(false);
                if (scenario == PreferredCase.DISABLED)
                    parameters.setDisableMigration(true);
                parameters.setMaxUdpPayloadSize(1452);
                parameters.setPreferredAddress(address);
                trace.preferredCid = cid.getConnectionId();
                preferredCid.complete(cid);
            }, trace)) {
                var registered = new CompletableFuture<Void>();
                server.registerApplicationProtocol(KwikEndpoints.ALPN, new ApplicationProtocolConnectionFactory() {
                    @Override
                    public ApplicationProtocolConnection createConnection(String alpn, QuicConnection peer) {
                        try {
                            var connection = (ServerConnectionImpl) peer;
                            server.registerIssuedConnectionId(connection, preferredCid.join().getConnectionId());
                            // Kwik already has the separately registered preferred CID. Suppress additional handshake CIDs.
                            if (scenario == PreferredCase.TWO_CIDS)
                                connection.getConnectionIdManager().registerPeerCidLimit(1);
                            trace.peer = connection;
                            registered.complete(null);
                        } catch (RuntimeException failure) {
                            registered.completeExceptionally(failure);
                        }
                        return new ApplicationProtocolConnection() {
                            @Override
                            public void acceptPeerInitiatedStream(tech.kwik.core.QuicStream stream) {
                                try {
                                    byte[] buffer = new byte[512];
                                    int count;
                                    while ((count = stream.getInputStream().read(buffer)) != -1) {
                                        stream.getOutputStream().write(buffer, 0, count);
                                        stream.getOutputStream().flush();
                                    }
                                    trace.streamFinished.complete(null);
                                } catch (IOException failure) {
                                    relay.failure.completeExceptionally(failure);
                                }
                            }
                        };
                    }

                    @Override
                    public boolean enableDatagramExtension() {
                        return true;
                    }
                });
                server.start();
                var config = KwikEndpoints.config(version, false).setTpInitialDatagramFrameMaxData(65_535).setStreamMode(QuicChannelMode.STREAM);
                var channel = (QuicChannel) manager.connectAsync(original.getLocalSocketAddress(), initializer, config).get(8, TimeUnit.SECONDS);
                registered.get(5, TimeUnit.SECONDS);
                exchange.verify(channel, relay, trace);
                relay.failure.getNow(null);
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void awaitRemote(QuicChannel channel, SocketAddress address, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!address.equals(channel.getRemoteAddr()) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(address, channel.getRemoteAddr());
    }

    private static final class PreferredPeerSocket extends KwikDeferredDatagramSocket {
        PreferredPeerSocket(String host) throws SocketException {
            super(new InetSocketAddress(host, 0), false);
        }

        @Override
        public void setDeferred(boolean defer) {
            super.setDeferred(defer);
        }

        @Override
        public DatagramPacket take() {
            return super.take();
        }

        @Override
        public void forward(DatagramPacket datagram) throws IOException {
            super.forward(datagram);
        }
    }

    private static final class ProbeTrace extends NullLogger {
        final         CompletableFuture<Void>   spareCidsAcknowledged = new CompletableFuture<>();
        final         Map<Long, Set<Integer>>   issuedCids            = new HashMap<>();
        final         Set<Integer>              confirmedCids         = new HashSet<>();
        private final Set<Long>                 probes                = new HashSet<>();
        private final Version                   version;
        volatile      ServerConnectionImpl      peer;
        volatile      boolean                   reverseChallenge;
        volatile      byte[]                    expectedResponse;
        final         CompletableFuture<Void>   streamFinished        = new CompletableFuture<>();
        final         CompletableFuture<byte[]> pathResponse          = new CompletableFuture<>();

        final    PreferredPeerSocket socket;
        volatile byte[]              preferredCid;
        volatile byte[]              preferredClientCid;

        ProbeTrace(QuicVersion version, PreferredPeerSocket socket) {
            this.socket = socket;
            this.version = Version.of(version);
        }

        @Override
        public void error(String description) {
            System.out.println("Kwik: " + description);
        }

        volatile CompletableFuture<Void>      probeReceived = new CompletableFuture<>();
        volatile CompletableFuture<Void>      confirmed     = new CompletableFuture<>();
        final    LinkedBlockingQueue<Integer> large         = new LinkedBlockingQueue<>();

        synchronized void nextPath() {
            probes.clear();
            probeReceived = new CompletableFuture<>();
            confirmed = new CompletableFuture<>();
            large.clear();
        }

        void assertLargeDatagram() throws Exception {
            Integer size = large.poll(5, TimeUnit.SECONDS);
            assertNotNull(size, "Kwik did not authenticate a DATAGRAM");
            assertTrue(size > 1200 && size <= 1452);
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket && packet.getSize() > 1200 && packet.getFrames().stream().anyMatch(PingFrame.class::isInstance) && packet.getFrames().stream().allMatch(frame -> frame instanceof PingFrame || frame instanceof Padding)) {
                probes.add(packet.getPacketNumber());
                probeReceived.complete(null);
            }
            for (var frame : packet.getFrames()) {
                if (packet instanceof ShortHeaderPacket && frame instanceof AckFrame ack && !spareCidsAcknowledged.isDone()) {
                    issuedCids.forEach((number, sequences) -> {
                        if (ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number)))
                            confirmedCids.addAll(sequences);
                    });
                    if (confirmedCids.size() >= 2)
                        spareCidsAcknowledged.complete(null);
                }
                if (frame instanceof PathChallengeFrame challenge) {
                    if (reverseChallenge) {
                        reverseChallenge = false;
                        byte[] challengeBytes = new byte[8];
                        new SecureRandom().nextBytes(challengeBytes);
                        peer.send(new CompositeFrame(new PathResponseFrame(version, challenge.getData()), new PathChallengeFrame(version, challengeBytes)), ignored -> {
                        }, true);
                    }
                }
                if (frame instanceof PathResponseFrame response && Arrays.equals(response.getData(), expectedResponse)) {
                    pathResponse.complete(response.getData());
                }
                if (frame instanceof DatagramFrame data && data.getData().length == 1210) {
                    large.add(packet.getSize());
                }
            }
        }

        private final Map<QuicFrame, BiConsumer<DatagramPacket, Long>> routes = new IdentityHashMap<>();

        long sendFrom(PathRelay relay, DatagramSocket from, QuicFrame frame) throws Exception {
            var number = new CompletableFuture<Long>();
            BiConsumer<DatagramPacket, Long> route = (datagram, pn) -> {
                try {
                    datagram.setSocketAddress(relay.client);
                    if (frame instanceof PathResponseFrame && preferredClientCid != null && !Arrays.equals(datagram.getData(), datagram.getOffset() + 1, datagram.getOffset() + 1 + preferredClientCid.length, preferredClientCid, 0, preferredClientCid.length)) {
                        number.completeExceptionally(new AssertionError("response did not use the newly selected client CID"));
                        return;
                    }
                    if (frame instanceof PathResponseFrame && datagram.getLength() != 1200) {
                        number.completeExceptionally(new AssertionError("PATH_RESPONSE datagram length " + datagram.getLength()));
                        return;
                    }
                    if (from != null)
                        from.send(datagram);
                    number.complete(pn);
                } catch (IOException failure) {
                    number.completeExceptionally(failure);
                }
            };
            synchronized (this) {
                routes.put(frame, route);
            }
            socket.setDeferred(true);
            peer.send(frame, ignored -> {
            }, true);
            return number.get(3, TimeUnit.SECONDS);
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            if (datagram != null) {
                boolean routed = false;
                for (var packet : packets) {
                    for (var frame : packet.getFrames()) {
                        var route = routes.remove(frame);
                        if (route != null) {
                            route.accept(datagram, packet.getPacketNumber());
                            routed = true;
                        }
                    }
                }
                if (!routed) {
                    try {
                        socket.forward(datagram);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                }
            }
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof NewConnectionIdFrame cid && cid.getSequenceNr() > 1 && !spareCidsAcknowledged.isDone()) {
                            issuedCids.computeIfAbsent(packet.getPacketNumber(), n -> new HashSet<>()).add(cid.getSequenceNr());
                        }
                        if (frame instanceof AckFrame ack && ack.getAckedPacketNumbers().anyMatch(probes::contains)) {
                            confirmed.complete(null);
                        }
                    }
                }
            }
        }
    }

    // Passes both exposed addresses to one Kwik listener and controls which exchanges reach the wire.
    private static final class PathRelay implements AutoCloseable {
        private final    DatagramSocket                      original;
        private final    DatagramSocket                      preferred;
        private final    DatagramSocket                      bridge;
        private final    SocketAddress                       kwik;
        private final    ExecutorService                     workers   = Executors.newFixedThreadPool(3);
        private final    java.util.ArrayList<DatagramPacket> responses = new ArrayList<>();
        private volatile SocketAddress                       client;
        private volatile SocketAddress                       pinnedClient;
        volatile         InetSocketAddress                   oldClient;

        private boolean isOldClient(DatagramPacket packet) {
            var prior = oldClient;
            return prior != null && prior.getPort() == packet.getPort();
        }

        final    Map<String, SocketAddress>         originalCandidates  = new ConcurrentHashMap<>();
        final    Map<String, SocketAddress>         preferredCandidates = new ConcurrentHashMap<>();
        volatile int                                cidLength;
        volatile boolean                            trackPreferredSource;
        final    LinkedBlockingQueue<SocketAddress> preferredSources    = new LinkedBlockingQueue<>();

        private synchronized void pinClient(SocketAddress source) {
            pinnedClient = source;
            client = source;
        }

        private synchronized boolean selectClient(SocketAddress source) {
            if (pinnedClient != null && !pinnedClient.equals(source))
                return false;
            client = source;
            return true;
        }

        private volatile DatagramSocket               sendFrom;
        final            CompletableFuture<Integer>   firstPreferredPacket         = new CompletableFuture<>();
        final            AtomicInteger                preferredTrafficAfterRelease = new AtomicInteger();
        volatile         boolean                      discardFirstPreferred;
        volatile         boolean                      preferredOnly;
        volatile         boolean                      originalOnly;
        final            CompletableFuture<Void>      releasePreferred             = new CompletableFuture<>();
        final            CompletableFuture<Void>      failure                      = new CompletableFuture<>();
        final            LinkedBlockingQueue<Integer> baseDrops                    = new LinkedBlockingQueue<>();
        final            AtomicInteger                originalLarge                = new AtomicInteger();
        final            AtomicInteger                preferredLarge               = new AtomicInteger();
        volatile         boolean                      holdResponses;
        volatile         boolean                      blackholePreferred;

        PathRelay(DatagramSocket original, DatagramSocket preferred, DatagramSocket bridge, SocketAddress kwik) {
            this.original = original;
            this.preferred = preferred;
            this.bridge = bridge;
            this.kwik = kwik;
            sendFrom = original;
            workers.execute(() -> receive(original));
            workers.execute(() -> receive(preferred));
            workers.execute(this::send);
        }

        private void receive(DatagramSocket path) {
            var packet = new DatagramPacket(new byte[2048], 2048);
            try {
                while (!path.isClosed()) {
                    packet.setLength(packet.getData().length);
                    path.receive(packet);
                    if (path == preferred) {
                        if (trackPreferredSource && packet.getLength() == 1200)
                            preferredSources.add(packet.getSocketAddress());
                        boolean first = firstPreferredPacket.complete(packet.getLength());
                        releasePreferred.get();
                        if (originalOnly || isOldClient(packet) || first && discardFirstPreferred) {
                            continue;
                        }
                        preferredTrafficAfterRelease.incrementAndGet();
                        if (blackholePreferred && packet.getLength() >= 1200) {
                            if (packet.getLength() == 1200) {
                                baseDrops.add(1200);
                            }
                            continue;
                        }
                        if (!blackholePreferred) {
                            sendFrom = preferred;
                        }
                    } else if (preferredOnly) {
                        continue;
                    } else if (blackholePreferred && baseDrops.size() >= 3) {
                        sendFrom = original;
                    }
                    if (packet.getLength() > 1200 && (packet.getData()[0] & 0x80) == 0) {
                        (path == preferred ? preferredLarge : originalLarge).incrementAndGet();
                    }
                    if (oldClient != null && !isOldClient(packet) && packet.getLength() == 1200 && (packet.getData()[0] & 0x80) == 0) {
                        var cid = HexFormat.of().formatHex(packet.getData(), 1, 1 + cidLength);
                        (path == preferred ? preferredCandidates : originalCandidates).put(cid, packet.getSocketAddress());
                    }
                    if (!selectClient(packet.getSocketAddress()))
                        continue;
                    packet.setSocketAddress(kwik);
                    bridge.send(packet);
                }
            } catch (IOException | InterruptedException | ExecutionException error) {
                if (!path.isClosed() && !bridge.isClosed()) {
                    failure.completeExceptionally(error);
                }
            }
        }

        private void send() {
            var packet = new DatagramPacket(new byte[2048], 2048);
            try {
                while (!bridge.isClosed()) {
                    packet.setLength(packet.getData().length);
                    bridge.receive(packet);
                    packet.setSocketAddress(client);
                    sendToClient(packet);
                }
            } catch (IOException error) {
                if (!bridge.isClosed()) {
                    failure.completeExceptionally(error);
                }
            }
        }

        private synchronized void sendToClient(DatagramPacket packet) throws IOException {
            if (holdResponses) {
                byte[] bytes = Arrays.copyOf(packet.getData(), packet.getLength());
                responses.add(new DatagramPacket(bytes, bytes.length, packet.getSocketAddress()));
            } else {
                var path = sendFrom;
                if (!preferredOnly || path == preferred) {
                    path.send(packet);
                }
            }
        }

        synchronized void releaseResponses() throws IOException {
            holdResponses = false;
            for (var response : responses) {
                sendFrom.send(response);
            }
            responses.clear();
        }

        @Override
        public void close() {
            bridge.close();
            original.close();
            preferred.close();
            workers.shutdownNow();
        }
    }
}
