/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikInitialToken;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.LongHeaderPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.RetryPacket;
import static org.junit.jupiter.api.Assertions.*;

class QuicListenerKeyInteropTest {
    private static final byte[] FOREIGN_TOKEN = "foreign-token-to-request-retry".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] MESSAGE       = "listener-key-check\n".getBytes(StandardCharsets.US_ASCII);

    private static final ProtoInitializer ECHO = context -> {
        if (context.getChannel() instanceof QuicStreamChannel stream) {
            context.addLast(new QuicMessageByteBufDuplex());
            context.addLastDecoder(new LineBasedFrameHandler());
            context.addLast(new StringDuplex());
            stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
        }
    };

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    @Timeout(15)
    void rejectsChangedClientCidWithValidRetryToken(QuicVersion version) throws Exception {
        var manager = new NetManager();
        var opened = new AtomicInteger();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> opened.incrementAndGet(), KwikEndpoints.config(version, true));
            var trace = new RetryTrace();
            var socket = new InitialSocket(version, trace, true);
            var peer = (QuicClientConnectionImpl) newClient(listener.getListenPort(), version, trace, socket);
            var original = peer.getConnectionIdManager().getInitialConnectionId().clone();
            try {
                assertThrows(IOException.class, peer::connect);
                var issued = trace.takeRetry();
                assertTrue(trace.retries.isEmpty());
                assertTrue(issued.validateIntegrityTag(trace.firstInitial.get(2, TimeUnit.SECONDS).getDestinationConnectionId()));
                var second = trace.retryInitial.get(2, TimeUnit.SECONDS);
                assertArrayEquals(original, issued.getDestinationConnectionId());
                assertFalse(Arrays.equals(original, second.getSourceConnectionId()));
                assertArrayEquals(issued.getRetryToken(), second.getToken());
                assertArrayEquals(issued.getSourceConnectionId(), second.getDestinationConnectionId());
                var close = trace.serverInitials.stream().flatMap(packet -> packet.getFrames().stream()).filter(ConnectionCloseFrame.class::isInstance).map(ConnectionCloseFrame.class::cast).findFirst().orElseThrow();
                assertTrue(close.hasTransportError());
                assertEquals(11, close.getErrorCode());
                assertEquals(0, opened.get());
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    @Timeout(25)
    void restartedListenerRejectsOldRetryTokenAndStillAcceptsNewConnections(QuicVersion version) throws Exception {
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        var manager = new NetManager();
        try {
            var first = manager.bind(new InetSocketAddress("127.0.0.1", 0), ECHO, settings);
            int port = first.getListenPort();
            exchange(version, port);

            var trace = new RetryTrace();
            try (var socket = new DelayedInitialSocket(version, trace)) {
                var peer = newClient(port, version, trace, socket);
                var connection = CompletableFuture.runAsync(() -> {
                    try {
                        peer.connect();
                    } catch (IOException e) {
                        throw new java.util.concurrent.CompletionException(e);
                    }
                });
                try {
                    // Hold the second Initial on its original UDP socket until the listener restarts.
                    DatagramPacket delayed = socket.delayed.get(5, TimeUnit.SECONDS);
                    RetryPacket original = trace.takeRetry();
                    assertArrayEquals(original.getRetryToken(), trace.retryInitial.get(2, TimeUnit.SECONDS).getToken());
                    assertTrue(original.validateIntegrityTag(trace.firstInitial.get(2, TimeUnit.SECONDS).getDestinationConnectionId()));

                    first.close().get(5, TimeUnit.SECONDS);
                    var second = manager.bind(new InetSocketAddress("127.0.0.1", port), ECHO, settings);
                    assertEquals(port, second.getListenPort());

                    socket.deliver(delayed);
                    RetryPacket replacement = trace.takeRetry();
                    assertTrue(replacement.validateIntegrityTag(trace.retryInitial.join().getDestinationConnectionId()));
                    assertTrue(replacement.getRetryToken().length > 0);
                    assertFalse(Arrays.equals(original.getRetryToken(), replacement.getRetryToken()));
                } finally {
                    peer.close();
                    connection.handle((ignored, failure) -> null).get(6, TimeUnit.SECONDS);
                }
            }
            exchange(version, port);
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    @Timeout(20)
    void completesRetryWithOrWithoutFirstDatagramLoss(QuicVersion version, boolean dropFirstRetry) throws Exception {
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        var manager = new NetManager();
        var trace = new RetryTrace();
        try (var socket = new RetrySocket(version, trace, dropFirstRetry)) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ECHO, settings);
            exchange(version, listener.getListenPort(), socket, trace);
            assertEquals(dropFirstRetry, socket.dropped);
            if (dropFirstRetry) {
                assertTrue(trace.originalInitials.get() >= 2, "expected retransmission of the Initial with the same token");
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "V1,false", "V2,false", "V1,true", "V2,true" })
    @Timeout(15)
    void netaServerInitialRemainsTokenless(QuicVersion version, boolean retry) throws Exception {
        var manager = new NetManager();
        try {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ECHO, settings);
            var trace = new RetryTrace();
            var peer = retry ? newClient(listener.getListenPort(), version, trace, null) : KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
            try {
                peer.connect();
                assertEquals(version, peer.getQuicVersion());
                if (retry) {
                    var issued = trace.takeRetry();
                    assertTrue(issued.validateIntegrityTag(trace.firstInitial.get(2, TimeUnit.SECONDS).getDestinationConnectionId()));
                    assertArrayEquals(issued.getRetryToken(), trace.retryInitial.get(2, TimeUnit.SECONDS).getToken());
                }
                assertTrue(trace.retries.isEmpty(), "unexpected extra Retry");
                var stream = peer.createStream(true);
                stream.getOutputStream().write(MESSAGE);
                stream.getOutputStream().flush();
                assertArrayEquals(MESSAGE, stream.getInputStream().readNBytes(MESSAGE.length));
                assertFalse(trace.serverInitials.isEmpty(), "expected a protected Initial");
                for (var initial : trace.serverInitials) {
                    assertTrue(initial.getToken() == null || initial.getToken().length == 0);
                }
            } finally {
                peer.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    @Timeout(15)
    void netaServerReplacesUnreadableForeignRetryToken(QuicVersion version) throws Exception {
        byte[] unreadable = new byte[96];
        unreadable[0] = 'R';
        unreadable[1] = 1;
        var trace = new RetryTrace(unreadable);
        var manager = new NetManager();
        try {
            var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ECHO, settings);
            exchange(version, listener.getListenPort(), null, trace);
            assertArrayEquals(unreadable, trace.firstInitial.join().getToken());
            assertTrue(trace.retries.isEmpty(), "expected exactly one replacement Retry");
        } finally {
            manager.shutdown();
        }
    }

    private static void exchange(QuicVersion version, int port) throws Exception {
        exchange(version, port, null);
    }

    private static RetryTrace exchange(QuicVersion version, int port, DatagramSocket socket) throws Exception {
        return exchange(version, port, socket, new RetryTrace());
    }

    private static RetryTrace exchange(QuicVersion version, int port, DatagramSocket socket, RetryTrace trace) throws Exception {
        var peer = newClient(port, version, trace, socket);
        try {
            peer.connect();
            assertEquals(version, peer.getQuicVersion());
            RetryPacket retry = trace.takeRetry();
            assertTrue(retry.validateIntegrityTag(trace.firstInitial.get(2, TimeUnit.SECONDS).getDestinationConnectionId()));
            assertArrayEquals(retry.getRetryToken(), trace.retryInitial.get(2, TimeUnit.SECONDS).getToken());
            var stream = peer.createStream(true);
            stream.getOutputStream().write(MESSAGE);
            stream.getOutputStream().flush();
            assertArrayEquals(MESSAGE, stream.getInputStream().readNBytes(MESSAGE.length));
            return trace;
        } finally {
            peer.close();
        }
    }

    private static QuicClientConnection newClient(int port, QuicVersion version, RetryTrace trace, DatagramSocket socket) throws Exception {
        var initial = socket != null ? socket : new InitialSocket(version, trace, false);
        try {
            return KwikEndpoints.client(port, version).logger(trace).socketFactory(destination -> initial).build();
        } catch (Exception | Error failure) {
            initial.close();
            throw failure;
        }
    }

    private static class RetryTrace extends NullLogger {
        final byte[]                               offeredToken;
        final AtomicInteger                        originalInitials = new AtomicInteger();
        final LinkedBlockingQueue<RetryPacket>     retries          = new LinkedBlockingQueue<>();
        final ConcurrentLinkedQueue<InitialPacket> serverInitials   = new ConcurrentLinkedQueue<>();
        final CompletableFuture<InitialPacket>     firstInitial     = new CompletableFuture<>();
        final CompletableFuture<InitialPacket>     retryInitial     = new CompletableFuture<>();

        RetryTrace() {
            this(FOREIGN_TOKEN);
        }

        RetryTrace(byte[] offeredToken) {
            this.offeredToken = offeredToken;
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof RetryPacket retry) {
                retries.add(retry);
            } else if (packet instanceof InitialPacket initial) {
                serverInitials.add(initial);
            }
        }

        void sentInitial(InitialPacket initial) {
            if (Arrays.equals(offeredToken, initial.getToken())) {
                originalInitials.incrementAndGet();
                firstInitial.complete(initial);
            } else if (initial.getToken() != null && initial.getToken().length > 0) {
                retryInitial.complete(initial);
            }
        }

        RetryPacket takeRetry() throws InterruptedException {
            RetryPacket packet = retries.poll(4, TimeUnit.SECONDS);
            assertNotNull(packet, "listener did not send Retry");
            return packet;
        }
    }

    private static class InitialSocket extends DatagramSocket {
        private final KwikInitialToken token;
        private final RetryTrace       trace;
        private final boolean          changeRetryCid;

        InitialSocket(QuicVersion version, RetryTrace trace, boolean changeRetryCid) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.token = new KwikInitialToken(Version.of(version), trace.offeredToken);
            this.trace = trace;
            this.changeRetryCid = changeRetryCid;
        }

        @Override
        public final void send(DatagramPacket datagram) throws IOException {
            sendPrepared(token.apply(datagram, changeRetryCid, trace::sentInitial));
        }

        void sendPrepared(DatagramPacket datagram) throws IOException {
            super.send(datagram);
        }
    }

    private static final class RetrySocket extends InitialSocket {
        private final    Version version;
        private final    boolean dropFirstRetry;
        private volatile boolean dropped;

        RetrySocket(QuicVersion version, RetryTrace trace, boolean dropFirstRetry) throws SocketException {
            super(version, trace, false);
            this.version = version == QuicVersion.V1 ? Version.QUIC_version_1 : Version.QUIC_version_2;
            this.dropFirstRetry = dropFirstRetry;
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            super.receive(datagram);
            if (dropFirstRetry && !dropped && datagram.getLength() >= 5) {
                var header = ByteBuffer.wrap(datagram.getData(), datagram.getOffset(), datagram.getLength());
                byte flags = header.get();
                if (LongHeaderPacket.isLongHeaderPacket(flags, version) && header.getInt() == version.getId() && LongHeaderPacket.determineType(flags, version) == RetryPacket.class) {
                    dropped = true;
                    datagram.setLength(capacity);
                    super.receive(datagram);
                }
            }
        }
    }

    private static final class DelayedInitialSocket extends InitialSocket {
        final CompletableFuture<DatagramPacket> delayed = new CompletableFuture<>();
        final RetryTrace                        trace;

        DelayedInitialSocket(QuicVersion version, RetryTrace trace) throws SocketException {
            super(version, trace, false);
            this.trace = trace;
        }

        @Override
        void sendPrepared(DatagramPacket packet) throws IOException {
            if (trace.retries.isEmpty() && !delayed.isDone()) {
                super.sendPrepared(packet);
                return;
            }
            int start = packet.getOffset();
            byte[] data = Arrays.copyOfRange(packet.getData(), start, start + packet.getLength());
            delayed.complete(new DatagramPacket(data, data.length, packet.getSocketAddress()));
        }

        void deliver(DatagramPacket packet) throws IOException {
            super.sendPrepared(packet);
        }
    }
}
