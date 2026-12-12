/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.net.InetSocketAddress;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicWriteCreditTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.handshake.KwikTransportPeer;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.agent15.extension.Extension;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.tls.QuicTransportParametersExtension;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikStreamCountInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1,true", "true,V2,true", "false,V1,true", "false,V2,true", "true,V1,false", "true,V2,false", "false,V1,false", "false,V2,false" })
    void bothPeersOpenStreamsOnlyAfterCountUpgrade(boolean netaServer, QuicVersion version, boolean loss) throws Exception {
        var received = new ConcurrentHashMap<String, CompletableFuture<QuicStreamChannel>>();
        ProtoInitializer application = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String data)
                        received.computeIfAbsent(data, k -> new CompletableFuture<>()).complete(stream);
                });
            }
        };
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var config = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM).setTpInitialMaxStreamsBidi(0).setTpInitialMaxStreamsUni(0);
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        var trace = new KwikApplicationPacketTrace(gate);
        try (var socket = new KwikFeedbackSocket(gate)) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicConnectionImpl peer;
                QuicChannel channel;
                var incoming = new ConcurrentHashMap<Integer, CompletableFuture<QuicStream>>();
                var streamReceiver = new ApplicationProtocolConnection() {
                    @Override
                    public void acceptPeerInitiatedStream(QuicStream stream) {
                        incoming.computeIfAbsent(stream.getStreamId(), k -> new CompletableFuture<>()).complete(stream);
                    }
                };
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), application, config);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(destination -> socket).logger(trace).build();
                    KwikTransportPeer.configureClientHelloExtensions(client, extensions -> extensions.replaceAll(item -> item instanceof QuicTransportParametersExtension tp ? limits(tp, loss) : item));
                    client.setPeerInitiatedStreamCallback(streamReceiver::acceptPeerInitiatedStream);
                    client.connect();
                    channel = connected.get(5, TimeUnit.SECONDS);
                    peer = (QuicConnectionImpl) client;
                } else {
                    var accepted = new CompletableFuture<QuicConnectionImpl>();
                    server = KwikTransportPeer.openWithTransportEncoding(socket, version, tp -> limits(tp, loss), trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                        accepted.complete((QuicConnectionImpl) connection);
                        return streamReceiver;
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), application, config).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                var blocked = new Blocked(loss);
                gate.arm(peer, (packet, size) -> blocked.discard(packet));
                assertEquals(0, channel.getBidiMaxStreams());
                assertEquals(0, channel.getUniMaxStreams());
                assertThrows(IllegalStateException.class, channel::allocateBidiStreamId);
                assertThrows(IllegalStateException.class, channel::allocateUniStreamId);
                assertThrows(IllegalStateException.class, channel::newBidiStreamAsync);
                assertThrows(IllegalStateException.class, channel::newUniStreamAsync);
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                channel.upgradeBidiStreams(1).get(3, TimeUnit.SECONDS);
                channel.upgradeUniStreams(1).get(3, TimeUnit.SECONDS);
                assertEquals(Set.of(true, false), Set.of(blocked.received.poll(3, TimeUnit.SECONDS), blocked.received.poll(3, TimeUnit.SECONDS)));
                for (boolean bidi : List.of(true, false))
                    trace.sendAndAwaitAck(peer, new MaxStreamsFrame(1, bidi));

                var reverse = peer.createStream(true);
                writeLine(reverse, "peer-bidi");
                writeLine(peer.createStream(false), "peer-uni");
                var peerBidi = received.computeIfAbsent("peer-bidi", k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS);
                assertFalse(peerBidi.isUni());
                assertTrue(received.computeIfAbsent("peer-uni", k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS).isUni());
                assertEquals(1, channel.getBidiMaxStreams());
                assertEquals(1, channel.getUniMaxStreams());
                var bidi = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                var uni = channel.newUniStreamAsync().get(3, TimeUnit.SECONDS);
                assertEquals(netaServer ? 1 : 0, bidi.getStreamId());
                assertEquals(netaServer ? 3 : 2, uni.getStreamId());
                var firstWrite = bidi.sendRawData("neta-bidi".getBytes(US_ASCII));
                var uniWrite = uni.sendRawData("neta-uni".getBytes(US_ASCII));
                if (!loss) {
                    var reverseWrite = peerBidi.sendRawData("reverse".getBytes(US_ASCII));
                    assertEquals(0, channel.getQuicMonitor().getNegotiationMaxData());
                    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (QuicWriteCreditTestSupport.waitingWriters(channel) != 3 && System.nanoTime() < end)
                        Thread.sleep(5);
                    assertEquals(3, QuicWriteCreditTestSupport.waitingWriters(channel));
                    trace.sendAndAwaitAck(peer, new MaxDataFrame(1024));
                    for (var stream : List.of(bidi, uni, peerBidi))
                        awaitBlocked(trace, stream.getStreamId());
                    assertEquals(1024, channel.getQuicMonitor().getNegotiationMaxData());
                    for (Future<?> write : List.of(firstWrite, uniWrite, reverseWrite))
                        assertFalse(write.isDone());
                    for (var stream : List.of(bidi, uni, peerBidi))
                        trace.sendAndAwaitAck(peer, new MaxStreamDataFrame((int) stream.getStreamId(), 64));
                    reverseWrite.get(3, TimeUnit.SECONDS);
                    verifyData(reverse, "reverse");
                }
                firstWrite.get(3, TimeUnit.SECONDS);
                uniWrite.get(3, TimeUnit.SECONDS);
                verifyData(incoming.computeIfAbsent((int) bidi.getStreamId(), k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS), "neta-bidi");
                verifyData(incoming.computeIfAbsent((int) uni.getStreamId(), k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS), "neta-uni");
                trace.sendAndAwaitAck(peer, new MaxStreamsFrame(3, true));
                long lower = channel.allocateBidiStreamId();
                var higher = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                assertEquals(lower + 4, higher.getStreamId());
                var write = higher.sendRawData("higher-id".getBytes(US_ASCII));
                if (!loss) {
                    awaitBlocked(trace, higher.getStreamId());
                    trace.sendAndAwaitAck(peer, new MaxStreamDataFrame((int) higher.getStreamId(), 64));
                }
                write.get(3, TimeUnit.SECONDS);
                verifyData(incoming.computeIfAbsent((int) higher.getStreamId(), k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS), "higher-id");
                writeLine(incoming.computeIfAbsent((int) lower, k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS), "lower-id");
                assertEquals(lower, received.computeIfAbsent("lower-id", k -> new CompletableFuture<>()).get(3, TimeUnit.SECONDS).getStreamId());
                assertNotNull(channel.findStream(lower));
                channel.ping(2000).get(3, TimeUnit.SECONDS);
                assertTrue(blocked.received.isEmpty());
                assertEquals(loss ? Set.of(true, false) : Set.of(), blocked.dropped);
            } finally {
                if (client != null)
                    client.close();
                if (server != null)
                    server.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static Extension limits(QuicTransportParametersExtension tp, boolean explicit) {
        return explicit ? KwikTransportPeer.replaceTransportParameters(tp, id -> id == 8 || id == 9, new byte[] { 8, 1, 0, 9, 1, 0 }) : KwikTransportPeer.replaceTransportParameters(tp, id -> id >= 4 && id <= 9, new byte[0]);
    }

    private static void awaitBlocked(KwikApplicationPacketTrace trace, long id) throws Exception {
        trace.awaitReceived(frame -> frame instanceof StreamDataBlockedFrame blocked && blocked.getStreamId() == id && blocked.getStreamDataLimit() == 0);
    }

    private static void writeLine(QuicStream stream, String value) throws Exception {
        stream.getOutputStream().write((value + "\n").getBytes(US_ASCII));
        stream.getOutputStream().close();
    }

    private static void verifyData(QuicStream stream, String expected) throws Exception {
        var bytes = expected.getBytes(US_ASCII);
        assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
    }

    private static final class Blocked {
        final boolean                      loss;
        final Set<Boolean>                 dropped  = ConcurrentHashMap.newKeySet();
        final LinkedBlockingQueue<Boolean> received = new LinkedBlockingQueue<>();

        Blocked(boolean loss) {
            this.loss = loss;
        }

        boolean discard(QuicPacket packet) {
            var directions = new HashSet<Boolean>();
            for (var frame : packet.getFrames()) {
                if (frame instanceof StreamsBlockedFrame blocked && blocked.getStreamLimit() == 0)
                    directions.add(blocked.isBidirectional());
            }
            if (loss && dropped.addAll(directions))
                return true;
            received.addAll(directions);
            return false;
        }
    }
}
