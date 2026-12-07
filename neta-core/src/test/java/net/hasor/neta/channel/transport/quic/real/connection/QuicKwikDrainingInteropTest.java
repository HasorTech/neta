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
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicConnectionCloseException;
import net.hasor.neta.channel.transport.quic.QuicPacketNumberTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.QuicInteropErrorObserver;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikDrainingInteropTest {
    enum Mode {
        ZERO,
        MAX_CODE,
        EXPIRY
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,ZERO", "true,V2,ZERO", "false,V1,ZERO", "false,V2,ZERO", "true,V1,MAX_CODE", "true,V2,MAX_CODE", "false,V1,MAX_CODE", "false,V2,MAX_CODE", "true,V1,EXPIRY", "true,V2,EXPIRY" })
    void heldStreamPacketDuringDraining(boolean netaServer, QuicVersion version, Mode mode) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer);
        var connected = new CompletableFuture<QuicChannel>();
        var error = new CompletableFuture<QuicConnectionCloseException>();
        ProtoInitializer initializer = ctx -> ctx.addLastDecoder(QuicInteropErrorObserver.observeQuicError(QuicConnectionCloseException.class, (context, cause) -> error.complete(cause)));
        var manager = new NetManager();
        var trace = new DrainTrace();
        try (var socket = new DrainSocket()) {
            QuicClientConnectionImpl client = null;
            ServerConnector server = null;
            try {
                QuicConnectionImpl peer;
                QuicChannel neta;
                if (netaServer) {
                    var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = (QuicClientConnectionImpl) KwikEndpoints.client(listener.getListenPort(), version).socketFactory(address -> socket).logger(trace).build();
                    client.connect();
                    peer = client;
                    neta = connected.get(5, TimeUnit.SECONDS);
                } else {
                    var accepted = new CompletableFuture<QuicConnectionImpl>();
                    server = KwikEndpoints.server(socket, version, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, connection) -> {
                        accepted.complete((QuicConnectionImpl) connection);
                        return new ApplicationProtocolConnection() {
                        };
                    });
                    server.start();
                    neta = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, settings).get(5, TimeUnit.SECONDS);
                    peer = accepted.get(5, TimeUnit.SECONDS);
                }
                neta.ping(3000).get(4, TimeUnit.SECONDS);
                byte[] token = mode == Mode.EXPIRY ? rotateCid(client) : null;
                neta.ping(3000).get(4, TimeUnit.SECONDS);
                var closed = new CompletableFuture<Void>();
                neta.onClose(ignored -> closed.complete(null));
                var stream = peer.createStream(true);
                socket.holdStream = true;
                peer.send(new StreamFrame(stream.getStreamId(), new byte[720], true), lost -> {
                }, true);
                DatagramPacket held = socket.held.get(3, TimeUnit.SECONDS);
                assertEquals(stream.getStreamId(), trace.stream.get(3, TimeUnit.SECONDS).getStreamId());
                long base = mode == Mode.EXPIRY ? QuicPacketNumberTestSupport.simulateApplicationPtoBackoff(neta, 4) : 0;
                long code = mode == Mode.MAX_CODE ? (1L << 62) - 1 : 0;
                String reason = code == 0 ? "peer close" : "应用关闭 🚪";
                peer.send(new ConnectionCloseFrame(Version.of(version), code, false, reason), lost -> {
                }, true);
                var frame = trace.close.get(3, TimeUnit.SECONDS);
                assertEquals(0x1d, frame.getFrameType());
                assertEquals(code, frame.getErrorCode());
                closed.get(3, TimeUnit.SECONDS);
                var cause = error.get(3, TimeUnit.SECONDS);
                assertEquals(code, cause.getErrorCode());
                assertEquals(reason, cause.getReason());

                socket.observeReplies = true;
                socket.release(held);
                assertNull(socket.replies.poll(60, TimeUnit.MILLISECONDS));
                if (mode == Mode.EXPIRY) {
                    Thread.sleep(3 * base + 120);
                    socket.release(held);
                    assertNull(socket.replies.poll(60, TimeUnit.MILLISECONDS));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                    byte[] reset;
                    do {
                        socket.release(held);
                        reset = socket.replies.poll(50, TimeUnit.MILLISECONDS);
                    } while (reset == null && System.nanoTime() < deadline);
                    assertNotNull(reset);
                    assertTrue(reset.length >= 21 && reset.length < held.getLength());
                    assertEquals(1, (reset[0] & 0xff) >>> 6);
                    assertArrayEquals(token, Arrays.copyOfRange(reset, reset.length - 16, reset.length));
                }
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

    static byte[] rotateCid(QuicClientConnectionImpl client) throws Exception {
        byte[] cid;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while ((cid = client.nextDestinationConnectionId()) == null) {
            assertTrue(System.nanoTime() < deadline, "no spare peer CID");
            Thread.sleep(5);
        }
        for (var entry : client.getDestinationConnectionIds().values()) {
            if (Arrays.equals(entry.getConnectionId(), cid)) {
                byte[] token = entry.getStatelessResetToken();
                assertEquals(16, token.length);
                return token;
            }
        }
        throw new AssertionError("missing token for selected CID");
    }

    private static final class DrainTrace extends NullLogger {
        final CompletableFuture<StreamFrame>          stream = new CompletableFuture<>();
        final CompletableFuture<ConnectionCloseFrame> close  = new CompletableFuture<>();

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof StreamFrame data && data.getLength() == 720 && data.isFinal())
                            stream.complete(data);
                        if (frame instanceof ConnectionCloseFrame closing)
                            close.complete(closing);
                    }
                }
            }
        }
    }

    private static final class DrainSocket extends DatagramSocket {
        volatile boolean                           holdStream;
        volatile boolean                           observeReplies;
        final    CompletableFuture<DatagramPacket> held    = new CompletableFuture<>();
        final    BlockingQueue<byte[]>             replies = new LinkedBlockingQueue<>();

        DrainSocket() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            if (holdStream && packet.getLength() >= 720 && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                byte[] bytes = copy(packet);
                held.complete(new DatagramPacket(bytes, bytes.length, packet.getSocketAddress()));
                return;
            }
            super.send(packet);
        }

        void release(DatagramPacket packet) throws IOException {
            super.send(packet);
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            super.receive(packet);
            if (observeReplies)
                replies.add(copy(packet));
        }

        private static byte[] copy(DatagramPacket packet) {
            return Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
        }
    }
}
