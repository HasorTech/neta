/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikTransportCloseTrace;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.Padding;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.HandshakePacket;
import tech.kwik.core.packet.LongHeaderPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikUnconfirmedCloseInteropTest {
    enum Mode {
        TRANSPORT,
        APPLICATION,
        INITIALIZER_FAILURE,
        LOSS
    }

    @ParameterizedTest
    @CsvSource({ "V1,TRANSPORT", "V2,TRANSPORT", "V1,APPLICATION", "V2,APPLICATION", "V1,INITIALIZER_FAILURE", "V2,INITIALIZER_FAILURE", "V1,LOSS", "V2,LOSS" })
    void closeUsesBothProtectionLevels(QuicVersion version, Mode mode) throws Exception {
        var wire = Version.of(version);
        var trace = new CloseTrace(wire);
        var manager = new NetManager();
        boolean loseClose = mode == Mode.LOSS;
        try (var socket = new KwikDeferredDatagramSocket(false) {
            @Override
            public void receive(DatagramPacket p) throws IOException {
                int capacity = p.getLength();
                do {
                    p.setLength(capacity);
                    super.receive(p);
                    byte flags = p.getData()[p.getOffset()];
                    if (trace.watchForReply)
                        trace.lateReply.complete(null);
                    if (LongHeaderPacket.isLongHeaderPacket(flags, wire) && LongHeaderPacket.determineType(flags, wire) == HandshakePacket.class) {
                        trace.handshakes.add(copy(p));
                    } else if (loseClose && (flags & 0x80) == 0 && p.getLength() > 800) {
                        trace.lostApplication.complete(copy(p));
                    }
                } while (trace.lostApplication.isDone());
            }

            private byte[] copy(DatagramPacket p) {
                return Arrays.copyOfRange(p.getData(), p.getOffset(), p.getOffset() + p.getLength());
            }

            @Override
            public void send(DatagramPacket p) throws IOException {
                if (shouldDefer(p) || (p.getData()[p.getOffset()] & 0x80) != 0)
                    super.send(p);
            }
        }; var server = KwikEndpoints.serverWithRetryClock(socket, version, trace)) {
            trace.socket = socket;
            var accepted = new CompletableFuture<QuicConnectionImpl>();
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (proto, peer) -> {
                accepted.complete((QuicConnectionImpl) peer);
                return new ApplicationProtocolConnection() {
                };
            });
            server.start();
            var settings = KwikEndpoints.config(version, false);
            if (mode != Mode.INITIALIZER_FAILURE)
                settings.setConnectionIdLength(20);
            var pending = new CompletableFuture<Future<Long>>();
            var connectionToClose = new CompletableFuture<QuicChannel>();
            var cause = new IllegalStateException("private configuration detail");
            long error = mode == Mode.APPLICATION ? (1L << 62) - 1 : mode == Mode.INITIALIZER_FAILURE ? QuicErrorCode.INTERNAL_ERROR : 0;
            String reason = loseClose ? "x".repeat(850) : "停";
            // Run the close inline in the initializer, before handshake confirmation.
            var closing = connectionToClose.thenApply(channel -> mode == Mode.APPLICATION ? channel.closeWithApplicationError(error, reason) : channel.closeWithError(error, reason));
            var connect = manager.connectAsync(socket.getLocalSocketAddress(), ctx -> {
                if (ctx.getChannel() instanceof QuicChannel channel) {
                    assertTrue(QuicTlsTestSupport.handshakeKeysMatchConfirmation(channel, false));
                    if (mode == Mode.INITIALIZER_FAILURE) {
                        pending.complete(channel.ping());
                        throw cause;
                    }
                    connectionToClose.complete(channel);
                }
            }, settings);
            if (mode == Mode.INITIALIZER_FAILURE) {
                assertSame(cause, assertThrows(ExecutionException.class, () -> connect.get(4, TimeUnit.SECONDS)).getCause());
                var ping = pending.get(1, TimeUnit.SECONDS);
                assertThrows(ExecutionException.class, () -> ping.get(3, TimeUnit.SECONDS));
            } else {
                connect.onFailed(result -> connectionToClose.completeExceptionally(result.getCause()));
                var close = closing.get(3, TimeUnit.SECONDS);
                close.get(3, TimeUnit.SECONDS);
            }
            QuicPacket packet;
            if (loseClose) {
                var raw = trace.lostApplication.get(3, TimeUnit.SECONDS);
                var peer = accepted.get(3, TimeUnit.SECONDS);
                packet = new ShortHeaderPacket(wire);
                packet.parse(ByteBuffer.wrap(raw), trace.appKeys, 0, trace, peer.getSourceConnectionId().length);
                trace.verifyTransportTrigger(packet);
            } else {
                packet = trace.application.get(3, TimeUnit.SECONDS);
            }
            if (mode != Mode.INITIALIZER_FAILURE)
                assertTrue(packet.getSize() >= 42);
            checkClose(packet, mode == Mode.APPLICATION ? 0x1d : 0x1c, error, mode == Mode.INITIALIZER_FAILURE ? "" : reason);
            var copy = trace.readHandshakeClose();
            checkClose(copy, 0x1c, mode == Mode.APPLICATION ? QuicErrorCode.APPLICATION_ERROR : error, "");
            if (loseClose) {
                socket.setDeferred(true);
                accepted.get().send(trace.ping, ignored -> {
                }, true);
                trace.pingSent.get(3, TimeUnit.SECONDS);
                assertThrows(java.util.concurrent.TimeoutException.class, () -> trace.lateReply.get(150, TimeUnit.MILLISECONDS));
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void checkClose(QuicPacket packet, int type, long code, String reason) {
        var frames = packet.getFrames().stream().filter(f -> !(f instanceof Padding)).toList();
        assertEquals(1, frames.size());
        var close = assertInstanceOf(ConnectionCloseFrame.class, frames.get(0));
        assertEquals(type, close.getFrameType());
        assertEquals(code, close.getErrorCode());
        assertEquals(reason, close.getReasonPhrase());

    }

    private static final class CloseTrace extends NullLogger {
        final Version                       version;
        final LinkedBlockingQueue<byte[]>   handshakes      = new LinkedBlockingQueue<>();
        final CompletableFuture<QuicPacket> application     = new CompletableFuture<>();
        final CompletableFuture<byte[]>     lostApplication = new CompletableFuture<>();
        final PingFrame                     ping            = new PingFrame();
        final CompletableFuture<Void>       pingSent        = new CompletableFuture<>();
        final CompletableFuture<Void>       lateReply       = new CompletableFuture<>();
        KwikDeferredDatagramSocket socket;
        volatile boolean   watchForReply;
        volatile Aes128Gcm appKeys;
        volatile Aes128Gcm keys;

        private final KwikTransportCloseTrace wire = new KwikTransportCloseTrace();

        @Override
        public void decrypted(String label, byte[] payload) {
            wire.decrypted(label, payload);
        }

        void verifyTransportTrigger(QuicPacket packet) {
            Long trigger = wire.takeTrigger();
            if (packet.getFrames().stream().anyMatch(f -> f instanceof ConnectionCloseFrame close && close.getFrameType() == 0x1c)) {
                assertEquals(Long.valueOf(0), trigger, "trigger in authenticated transport close");
            }
        }

        CloseTrace(Version version) {
            this.version = version;
        }

        @Override
        public void secret(String label, byte[] secret) {
            if (label.equals("ClientApplicationTrafficSecret: "))
                appKeys = new Aes128Gcm(version, Role.Client, false, secret, null, this);
            if (label.equals("ClientHandshakeTrafficSecret: "))
                keys = new Aes128Gcm(version, Role.Client, false, secret, null, this);
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(ConnectionCloseFrame.class::isInstance)) {
                verifyTransportTrigger(packet);
                application.complete(packet);
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            if (datagram != null && packets.stream().anyMatch(p -> p instanceof ShortHeaderPacket && p.getFrames().stream().anyMatch(f -> f == ping))) {
                try {
                    watchForReply = true;
                    socket.forward(datagram);
                    pingSent.complete(null);
                } catch (IOException failure) {
                    pingSent.completeExceptionally(failure);
                }
            }
        }

        HandshakePacket readHandshakeClose() throws Exception {
            long largest = -1;
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (true) {
                var bytes = handshakes.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull(bytes, "missing Handshake close copy");
                var packet = new HandshakePacket(version);
                packet.parse(ByteBuffer.wrap(bytes), keys, largest, this, 0);
                verifyTransportTrigger(packet);
                largest = Math.max(largest, packet.getPacketNumber());
                if (packet.getFrames().stream().anyMatch(ConnectionCloseFrame.class::isInstance))
                    return packet;
            }
        }
    }
}
