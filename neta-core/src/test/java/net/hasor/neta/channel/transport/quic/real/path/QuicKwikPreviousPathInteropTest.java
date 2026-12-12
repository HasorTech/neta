/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicPathTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.*;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.DatagramSocketFactory;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class QuicKwikPreviousPathInteropTest {
    enum Mode {
        NORMAL,
        DROP,
        CROSS,
        FIRST
    }

    @ParameterizedTest
    @CsvSource({ "V1,NORMAL", "V2,NORMAL", "V1,DROP", "V2,DROP", "V1,CROSS", "V2,CROSS", "V1,FIRST", "V2,FIRST" })
    void revalidatesPreviousPathAfterRebinding(QuicVersion version, Mode mode) throws Exception {
        var manager = new NetManager();
        var connected = new CompletableFuture<QuicChannel>();
        var trace = new PathTrace(version);
        try (var sockets = new RebindingSockets(trace)) {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                if (context.getChannel() instanceof QuicStreamChannel stream) {
                    context.addLast(new QuicMessageByteBufDuplex());
                    context.addLastDecoder(new LineBasedFrameHandler());
                    context.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            KwikEndpoints.onConnection(listener, connected::complete);
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(sockets).build();
            try {
                trace.connectionIds = peer.getConnectionIdManager();
                trace.cidLength = peer.getSourceConnectionId().length;
                peer.connect();
                var channel = connected.get(5, TimeUnit.SECONDS);
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                echo(peer, "before-rebinding");
                int previous = ((InetSocketAddress) channel.getRemoteAddr()).getPort();
                assertEquals(sockets.firstPort, previous);

                trace.capture = true;
                peer.addLocalAddress(null);
                int current = sockets.second.getLocalPort();
                boolean drops = mode == Mode.DROP || mode == Mode.FIRST;
                trace.dropOld = drops;
                trace.dropFirst = mode == Mode.FIRST;
                trace.crossOld = mode == Mode.CROSS || mode == Mode.FIRST;
                trace.observe = true;
                sockets.rebind(peer, current, previous);
                echo(peer, "after-rebinding");
                assertEquals(current, ((InetSocketAddress) channel.getRemoteAddr()).getPort());

                Observation first = trace.previousResponses.poll(4, TimeUnit.SECONDS);
                Observation onRebound = trace.currentResponses.poll(4, TimeUnit.SECONDS);
                assertNotNull(first, trace.history::toString);
                assertNotNull(onRebound, trace.history::toString);
                assertNotEquals(onRebound.token, first.token);
                assertTrue(trace.challenges.containsAll(List.of(first.token, onRebound.token)));
                assertEquals(drops, first.dropped);
                if (mode == Mode.FIRST) {
                    Observation retry = trace.previousResponses.poll(4, TimeUnit.SECONDS);
                    assertNotNull(retry, trace.history::toString);
                    assertFalse(retry.dropped);
                    assertNotEquals(first.token, retry.token);
                    assertTrue(trace.challenges.contains(retry.token));
                    assertEquals(current, retry.sourcePort);
                } else if (mode == Mode.CROSS) {
                    assertEquals(current, first.sourcePort);
                } else if (mode == Mode.NORMAL) {
                    assertEquals(previous, first.sourcePort);
                }
                if (mode == Mode.DROP) {
                    assertTrue(QuicPathTestSupport.previousPathProbePending(channel));
                }
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(mode == Mode.DROP ? 5000 : 500);
                while (QuicPathTestSupport.previousPathProbePending(channel) && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertFalse(QuicPathTestSupport.previousPathProbePending(channel));
                assertEquals(mode != Mode.DROP, QuicPathTestSupport.fallbackPathPresent(channel));
                channel.ping(3000).get(4, TimeUnit.SECONDS);

                if (mode == Mode.DROP) {
                    trace.dropOld = false;
                    trace.previousResponses.clear();
                    sockets.rebind(peer, previous, current);
                    echo(peer, "return-to-previous-port" + ".".repeat(1200));
                    assertEquals(previous, ((InetSocketAddress) channel.getRemoteAddr()).getPort());
                    channel.ping(3000).get(4, TimeUnit.SECONDS);
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                    boolean revisited = false;
                    while (!revisited && System.nanoTime() < deadline) {
                        Observation response = trace.previousResponses.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                        revisited = response != null && response.sourcePort == previous && !response.dropped && !response.token.equals(first.token) && trace.challenges.contains(response.token);
                    }
                    assertTrue(revisited);
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1", "V2" })
    void lateStreamFromOriginalPortEchoesOnNewPort(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var ready = new CompletableFuture<QuicChannel>();
        var wire = new PathWire(version);
        try (var old = new ObservedSocket(wire); var current = new ObservedSocket(wire)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), KwikStreamExchange.echo(), KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM));
            KwikEndpoints.onConnection(listener, ready::complete);
            var opens = new AtomicInteger();
            var trace = new TwoPortTrace(old, current, wire, false);
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> opens.getAndIncrement() == 0 ? old : current).build();
            try {
                peer.connect();
                var channel = ready.get(3, TimeUnit.SECONDS);
                trace.sendAndAwaitAck(peer, new PingFrame());
                assertEquals(old.getLocalSocketAddress(), channel.getRemoteAddr());
                peer.addLocalAddress(null);
                var stream = peer.createStream(true);
                wire.arm(peer, stream.getStreamId());
                byte[] payload = "from-original-port\n".getBytes(US_ASCII);
                old.hold(true);
                current.hold(true);
                stream.getOutputStream().write(payload);
                stream.getOutputStream().flush();
                var late = trace.held.get(3, TimeUnit.SECONDS);
                trace.sendAndAwaitAck(peer, trace.ping);
                assertTrue(trace.pingNumber > trace.streamNumber);
                assertEquals(current.getLocalSocketAddress(), channel.getRemoteAddr());
                old.sendDirect(late);
                assertArrayEquals(payload, stream.getInputStream().readNBytes(payload.length));
                assertEquals(current.getLocalPort(), wire.echoPort.get(3, TimeUnit.SECONDS));
                assertEquals(current.getLocalSocketAddress(), channel.getRemoteAddr());
                peer.changeAddress(current.getLocalPort());
                old.hold(false);
                current.hold(false);
                echo(peer, "after-reordering");
                trace.sendAndAwaitAck(peer, new PingFrame());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    void failedCandidateFallsBackOnlyIfPreviousPathIsValidated(QuicVersion version, boolean failBoth) throws Exception {
        var manager = new NetManager();
        var ready = new CompletableFuture<QuicChannel>();
        var request = new CompletableFuture<QuicStreamChannel>();
        var wire = new PathWire(version);
        try (var old = new ObservedSocket(wire); var current = new ObservedSocket(wire)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> {
                        if ("after-fallback".equals(event.getData()))
                            request.complete(stream);
                    });
                }
            }, KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM));
            KwikEndpoints.onConnection(listener, ready::complete);
            var opens = new AtomicInteger();
            var trace = new TwoPortTrace(old, current, wire, !failBoth);
            var peer = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).logger(trace).socketFactory(dst -> opens.getAndIncrement() == 0 ? old : current).build();
            try {
                peer.connect();
                var channel = ready.get(3, TimeUnit.SECONDS);
                var stream = peer.createStream(true);
                byte[] bytes = "after-fallback\n".getBytes(US_ASCII);
                stream.getOutputStream().write(bytes);
                stream.getOutputStream().flush();
                var serverStream = request.get(3, TimeUnit.SECONDS);
                var closed = new CompletableFuture<Void>();
                channel.onClose(ignored -> closed.complete(null));
                trace.sendAndAwaitAck(peer, new PingFrame());
                peer.addLocalAddress(null);
                wire.arm(peer, stream.getStreamId());
                old.dropChallenges = failBoth;
                current.dropChallenges = true;
                old.hold(true);
                current.hold(true);
                trace.sendAndAwaitAck(peer, trace.ping);
                assertEquals(current.getLocalSocketAddress(), channel.getRemoteAddr());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                while (!channel.isClose() && current.getLocalSocketAddress().equals(channel.getRemoteAddr()) && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(Set.of(old.getLocalPort(), current.getLocalPort()), wire.probes);
                assertEquals(failBoth, channel.isClose());
                if (failBoth) {
                    closed.get(3, TimeUnit.SECONDS);
                    assertFalse(QuicPathTestSupport.hasApplicationAckHistory(channel));
                    assertFalse(QuicPathTestSupport.hasActivePeerCid(channel));
                    QuicPathTestSupport.assertRetiredPathsReleased(channel);
                    assertThrows(java.util.concurrent.ExecutionException.class, () -> serverStream.sendData("after-fallback\n").get(2, TimeUnit.SECONDS));
                    assertThrows(java.util.concurrent.TimeoutException.class, () -> wire.close.get(200, TimeUnit.MILLISECONDS));
                    assertFalse(wire.echoPort.isDone());
                } else {
                    assertEquals(old.getLocalSocketAddress(), channel.getRemoteAddr());
                    old.hold(false);
                    current.hold(false);
                    serverStream.sendData("after-fallback\n").get(3, TimeUnit.SECONDS);
                    assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
                    assertEquals(old.getLocalPort(), wire.echoPort.get(3, TimeUnit.SECONDS));
                    trace.sendAndAwaitAck(peer, new PingFrame());
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class TwoPortTrace extends KwikApplicationPacketTrace {
        final    ObservedSocket                    original;
        final    ObservedSocket                    current;
        final    PathWire                          wire;
        volatile Aes128Gcm                         outbound;
        final    CompositeFrame                    ping         = new CompositeFrame(new PingFrame(), new Padding(1100));
        final    CompletableFuture<DatagramPacket> held         = new CompletableFuture<>();
        volatile long                              streamNumber = -1;
        volatile long                              pingNumber   = -1;

        final boolean allowOriginalResponse;

        TwoPortTrace(ObservedSocket original, ObservedSocket current, PathWire wire, boolean allowOriginalResponse) {
            this.allowOriginalResponse = allowOriginalResponse;
            this.original = original;
            this.current = current;
            this.wire = wire;
        }

        @Override
        public void secret(String label, byte[] value) {
            if ("ServerApplicationTrafficSecret: ".equals(label))
                wire.inbound = new Aes128Gcm(wire.version, Role.Server, false, value, null, new NullLogger());
            else if ("ClientApplicationTrafficSecret: ".equals(label))
                outbound = new Aes128Gcm(wire.version, Role.Client, false, value, null, new NullLogger());
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            super.received(time, datagram, packet);
            if (packet instanceof ShortHeaderPacket)
                wire.observe(packet.getPacketNumber());
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            var datagram = original.takeDeferred();
            if (datagram == null)
                datagram = current.takeDeferred();
            if (datagram == null)
                return;
            for (var packet : packets) {
                boolean streamData = packet.getFrames().stream().anyMatch(StreamFrame.class::isInstance);
                if (streamData && !held.isDone()) {
                    streamNumber = packet.getPacketNumber();
                    held.complete(datagram);
                }
                if (packet.getFrames().contains(ping)) {
                    assertFalse(streamData, "the new path PING must not deliver stream data");
                    pingNumber = packet.getPacketNumber();
                    try {
                        current.sendDirect(datagram);
                    } catch (IOException failure) {
                        throw new UncheckedIOException(failure);
                    }
                    return;
                }
                if (allowOriginalResponse && packet instanceof ShortHeaderPacket) {
                    var response = packet.getFrames().stream().filter(PathResponseFrame.class::isInstance).findFirst().orElse(null);
                    if (response != null) {
                        sendOriginalResponse(datagram, packet, response);
                        return;
                    }
                }
            }
        }

        private void sendOriginalResponse(DatagramPacket datagram, QuicPacket packet, QuicFrame response) {
            // Keep the original PN and CID. An ACK bundled with the response would move the
            // active path on its own, bypassing the fallback that this case needs to test.
            var probe = new ShortHeaderPacket(wire.version, packet.getDestinationConnectionId(), List.of(response, new Padding(1200)));
            probe.setPacketNumber(packet.getPacketNumber());
            byte[] bytes = probe.generatePacketBytes(outbound);
            try {
                original.sendDirect(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    private static void echo(QuicClientConnectionImpl peer, String value) throws IOException {
        byte[] bytes = (value + "\n").getBytes(US_ASCII);
        var stream = peer.createStream(true);
        stream.getOutputStream().write(bytes);
        stream.getOutputStream().flush();
        assertArrayEquals(bytes, stream.getInputStream().readNBytes(bytes.length));
    }

    private record Observation(boolean previous, int sourcePort, boolean dropped, String token) {

        @Override
        public String toString() {
            return "Observation[previous=" + this.previous + ", sourcePort=" + this.sourcePort + ", dropped=" + this.dropped + ", token=" + this.token + "]";
        }
    }

    private static final class PathTrace extends NullLogger {
        final    Set<String>                            challenges        = ConcurrentHashMap.newKeySet();
        final    LinkedBlockingQueue<Observation>       previousResponses = new LinkedBlockingQueue<>();
        final    LinkedBlockingQueue<Observation>       currentResponses  = new LinkedBlockingQueue<>();
        final    ThreadLocal<Observation>               outgoing          = new ThreadLocal<>();
        final    java.util.Queue<String>                history           = new java.util.concurrent.ConcurrentLinkedQueue<>();
        final    QuicVersion                            version;
        final    KwikApplicationDatagramReader          inbound;
        volatile tech.kwik.core.cid.ConnectionIdManager connectionIds;
        volatile int                                    cidLength;
        volatile boolean                                capture;
        volatile boolean                                observe;
        volatile boolean                                dropOld;
        volatile boolean                                dropFirst;
        volatile boolean                                crossOld;

        PathTrace(QuicVersion version) {
            this.version = version;
            this.inbound = new KwikApplicationDatagramReader(version, Role.Server);
        }

        @Override
        public void secret(String label, byte[] value) {
            this.inbound.secret(label, value);
        }

        void onDatagram(DatagramPacket datagram, int localPort) {
            if (!this.capture) {
                return;
            }
            try {
                var packet = this.inbound.read(datagram, this.cidLength);
                if (packet == null) {
                    return;
                }
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathChallengeFrame challenge) {
                        var cid = packet.getDestinationConnectionId();
                        var active = this.connectionIds.getActiveConnectionIds().stream().anyMatch(value -> Arrays.equals(value, cid));
                        var token = HexFormat.of().formatHex(challenge.getData());
                        history.add(version + " UDP RX port " + localPort + " PN " + packet.getPacketNumber() + " DCID " + HexFormat.of().formatHex(cid) + " active=" + active + " PATH_CHALLENGE " + token);
                    }
                }
            } catch (IOException failure) {
                history.add(version + " UDP RX port " + localPort + ": " + failure.getMessage());
            }
        }

        @Override
        public void warn(String message) {
            history.add(message);
        }

        @Override
        public void error(String message) {
            history.add(message);
        }

        @Override
        public void error(String message, Throwable error) {
            history.add(message + ": " + error);
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            this.inbound.received(packet);
            for (var frame : packet.getFrames()) {
                if (frame instanceof PathChallengeFrame challenge) {
                    var token = HexFormat.of().formatHex(challenge.getData());
                    challenges.add(token);
                    var cid = HexFormat.of().formatHex(packet.getDestinationConnectionId());
                    history.add(version + " RX PN " + packet.getPacketNumber() + " DCID " + cid + " PATH_CHALLENGE " + token);
                }
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            var route = outgoing.get();
            outgoing.remove();
            if (route == null) {
                for (var packet : packets) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof PathResponseFrame response) {
                            var token = HexFormat.of().formatHex(response.getData());
                            history.add(version + " TX PN " + packet.getPacketNumber() + " PATH_RESPONSE " + token + " without a UDP socket send");
                        }
                    }
                }
                return;
            }
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof PathResponseFrame response) {
                        if (dropFirst && route.previous && route.dropped) {
                            dropOld = false;
                            dropFirst = false;
                        }
                        var observed = new Observation(route.previous, route.sourcePort, route.dropped, HexFormat.of().formatHex(response.getData()));
                        history.add(version + " TX PN " + packet.getPacketNumber() + " " + observed);
                        (observed.previous ? previousResponses : currentResponses).add(observed);
                    }
                }
            }
        }
    }

    /** Kwik closes the old socket on a public address change. Bind its port again as the alternate. */
    private static final class RebindingSockets implements DatagramSocketFactory, AutoCloseable {
        private final PathTrace             trace;
        private final List<RebindingSocket> opened = new java.util.ArrayList<>();
        private       int                   firstPort;
        private       RebindingSocket       second;

        RebindingSockets(PathTrace trace) {
            this.trace = trace;
        }

        @Override
        public DatagramSocket createSocket(InetAddress destination) throws SocketException {
            var socket = bind(0);
            if (firstPort == 0)
                firstPort = socket.getLocalPort();
            else
                second = socket;
            return socket;
        }

        @Override
        public DatagramSocket createSocket(InetAddress destination, Integer port) throws SocketException {
            return port == null ? createSocket(destination) : bind(port);
        }

        private RebindingSocket bind(int port) throws SocketException {
            var socket = new RebindingSocket(port);
            opened.add(socket);
            return socket;
        }

        synchronized void rebind(QuicClientConnectionImpl peer, int activePort, int previousPort) throws SocketException {
            // Kwik can send from the new port as soon as it becomes active. Keep sends paused
            // until the previous port can receive the first PATH_CHALLENGE.
            peer.changeAddress(activePort);
            peer.addLocalAddress(previousPort);
        }

        @Override
        public void close() {
            opened.forEach(DatagramSocket::close);
        }

        private final class RebindingSocket extends DatagramSocket {
            RebindingSocket(int port) throws SocketException {
                super(new InetSocketAddress("127.0.0.1", port));
            }

            @Override
            public void receive(DatagramPacket packet) throws IOException {
                super.receive(packet);
                trace.onDatagram(packet, getLocalPort());
            }

            @Override
            public void send(DatagramPacket packet) throws IOException {
                if (!trace.capture) {
                    super.send(packet);
                    return;
                }
                synchronized (RebindingSockets.this) {
                    // A send assembled on the old socket may reach this method after it closes.
                    if (isClosed()) {
                        return;
                    }
                    boolean previous = getLocalPort() == firstPort;
                    boolean usePolicy = trace.observe;
                    var source = usePolicy && previous && trace.crossOld ? second : this;
                    boolean dropped = usePolicy && previous && trace.dropOld;
                    if (!dropped) {
                        source.sendDirect(packet);
                    }
                    trace.outgoing.set(new Observation(previous, source.getLocalPort(), dropped, null));
                }
            }

            private void sendDirect(DatagramPacket packet) throws IOException {
                super.send(packet);
            }
        }
    }

    private static final class PathWire {
        final            Version                    version;
        final            Set<Integer>               probes   = ConcurrentHashMap.newKeySet();
        final            CompletableFuture<Integer> echoPort = new CompletableFuture<>();
        final            CompletableFuture<Void>    close    = new CompletableFuture<>();
        volatile         Aes128Gcm                  inbound;
        private          long                       largest  = -1;
        private          int                        cidLength;
        private volatile long                       stream   = -1;

        PathWire(QuicVersion version) {
            this.version = Version.of(version);
        }

        void arm(QuicClientConnectionImpl peer, long streamId) {
            assertNotNull(inbound);
            cidLength = peer.getSourceConnectionId().length;
            stream = streamId;
        }

        synchronized void observe(long number) {
            largest = Math.max(largest, number);
        }

        synchronized boolean discard(DatagramPacket datagram, int port, boolean dropChallenges) throws IOException {
            int start = datagram.getOffset();
            if (stream < 0 || (datagram.getData()[start] & 0x80) != 0)
                return false;
            byte[] copy = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
            var packet = new ShortHeaderPacket(version);
            try {
                packet.parse(ByteBuffer.wrap(copy), inbound, largest, new NullLogger(), cidLength);
            } catch (Exception failure) {
                throw new IOException("Cannot decode protected path-test datagram at port " + port, failure);
            }
            boolean challenge = false;
            for (var frame : packet.getFrames()) {
                if (frame instanceof StreamFrame data && data.getStreamId() == stream)
                    echoPort.complete(port);
                if (frame instanceof ConnectionCloseFrame)
                    close.complete(null);
                if (frame instanceof PathChallengeFrame) {
                    probes.add(port);
                    challenge = true;
                }
            }
            return challenge && dropChallenges;
        }
    }

    private static final class ObservedSocket extends KwikDeferredDatagramSocket {
        private final    PathWire wire;
        volatile         boolean  dropChallenges;
        private volatile boolean  deferDatagrams;

        ObservedSocket(PathWire wire) throws IOException {
            super(false);
            this.wire = wire;
        }

        void hold(boolean defer) {
            this.deferDatagrams = defer;
        }

        @Override
        protected boolean shouldDefer(DatagramPacket packet) {
            return deferDatagrams;
        }

        DatagramPacket takeDeferred() {
            return take();
        }

        void sendDirect(DatagramPacket datagram) throws IOException {
            forward(datagram);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            do {
                datagram.setLength(capacity);
                super.receive(datagram);
            } while (wire != null && wire.discard(datagram, getLocalPort(), dropChallenges));
        }
    }
}
