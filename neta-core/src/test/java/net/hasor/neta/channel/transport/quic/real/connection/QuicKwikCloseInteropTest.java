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
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.channel.transport.quic.real.KwikTransportCloseTrace;
import net.hasor.neta.channel.transport.quic.real.QuicInteropErrorObserver;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikCloseInteropTest {
    enum Mode {
        LONG,
        SHORT,
        FULL_WINDOW,
        ORDINARY,
        APPLICATION,
        LOST_TRANSPORT,
        BACKOFF,
        MIXED
    }

    @ParameterizedTest
    @CsvSource({ "false,V1,LONG", "true,V1,LONG", "false,V2,LONG", "true,V2,LONG", "false,V1,SHORT", "true,V1,SHORT", "false,V2,SHORT", "true,V2,SHORT", "false,V1,APPLICATION", "true,V1,APPLICATION", "false,V2,APPLICATION", "true,V2,APPLICATION", "true,V1,BACKOFF", "true,V2,BACKOFF", "true,V1,MIXED", "true,V2,MIXED", "true,V1,LOST_TRANSPORT", "true,V2,LOST_TRANSPORT", "false,V1,ORDINARY", "true,V1,ORDINARY", "false,V2,ORDINARY", "true,V2,ORDINARY", "false,V1,FULL_WINDOW", "true,V1,FULL_WINDOW", "false,V2,FULL_WINDOW", "true,V2,FULL_WINDOW" })
    void establishedTransportClosePreservesReasonAndPacketSize(boolean netaServer, QuicVersion version, Mode mode) throws Exception {
        exchange(netaServer, version, mode == Mode.SHORT || mode == Mode.FULL_WINDOW, (channel, manager, listener, client, socket, trace) -> {
            boolean application = mode == Mode.APPLICATION;
            boolean delayed = mode == Mode.BACKOFF || mode == Mode.MIXED;
            boolean longReason = delayed || application || mode == Mode.LONG || mode == Mode.LOST_TRANSPORT;
            boolean loss = netaServer && (delayed || application || mode == Mode.LOST_TRANSPORT);
            socket.observeClose = loss;
            socket.dropsRemaining = delayed ? 2 : loss ? 1 : 0;
            long basePto = delayed ? QuicPacketNumberTestSupport.simulateApplicationPtoBackoff(channel, 4) : 0;
            String reason = longReason ? "停🙂".repeat(700) : "停";
            if (application) {
                assertThrows(IllegalArgumentException.class, () -> channel.closeWithApplicationError(1L << 62, reason));
                channel.closeWithApplicationError((1L << 62) - 1, reason).get(4, TimeUnit.SECONDS);
            } else if (mode == Mode.ORDINARY) {
                channel.close().get(4, TimeUnit.SECONDS);
            } else if (mode == Mode.FULL_WINDOW) {
                QuicPacketNumberTestSupport.closeWithFullWindow(channel, reason).get(4, TimeUnit.SECONDS);
            } else {
                channel.closeWithError(QuicErrorCode.NO_ERROR, reason).get(4, TimeUnit.SECONDS);
            }
            if (loss) {
                byte[] first = socket.closes.poll(4, TimeUnit.SECONDS);
                assertNotNull(first);
                if (delayed) {
                    Thread.sleep(3 * basePto + 120);
                    var target = new InetSocketAddress("127.0.0.1", listener.getListenPort());
                    var impl = (tech.kwik.core.impl.QuicClientConnectionImpl) client;
                    byte[] dcid = trace.destinationId;
                    byte[] scid = impl.getSourceConnectionId();
                    QuicVersion other = version == QuicVersion.V1 ? QuicVersion.V2 : QuicVersion.V1;
                    if (mode == Mode.MIXED) {
                        socket.expectSilence(target, initial(other, dcid, scid, 1200));
                        socket.expectSilence(target, initial(version, dcid, scid, 100), initial(other, dcid, scid, 1100));
                        socket.expectSilence(target, initial(other, dcid, scid, 1100), initial(version, dcid, scid, 100));
                        socket.probe(target, initial(other, dcid, scid, 1000), initial(version, dcid, scid, 100), initial(version, dcid, scid, 100));
                    } else {
                        socket.expectSilence(target, initial(version, dcid, scid, 1199));
                        socket.probe(target, initial(version, dcid, scid, 1200));
                    }
                    assertArrayEquals(first, socket.closes.poll(2, TimeUnit.SECONDS));
                    // After the first repeat the terminal route requires two more arrivals.
                    // Supply one explicitly before Kwik sends the short-header stream probe.
                    socket.probe(target, initial(version, dcid, scid, 1200));
                }
                var probe = client.createStream(true).getOutputStream();
                probe.write(new byte[900]);
                probe.close();
                assertArrayEquals(first, socket.closes.poll(4, TimeUnit.SECONDS));
            }
            var observed = trace.close.get(5, TimeUnit.SECONDS);
            assertEquals(application ? 0x1d : 0x1c, observed.frame.getFrameType());
            assertEquals(application ? (1L << 62) - 1 : 0L, observed.frame.getErrorCode());
            String wireReason = observed.frame.getReasonPhrase();
            if (mode == Mode.ORDINARY) {
                assertEquals("", wireReason);
                assertEquals(Long.valueOf(0), observed.trigger, "trigger in authenticated transport close");
            } else if (longReason) {
                int length = wireReason.getBytes(StandardCharsets.UTF_8).length;
                assertTrue(length > 1000 && length <= 1200);
                assertTrue(reason.startsWith(wireReason));
                assertTrue(observed.size <= 1200);
            } else {
                assertEquals(reason, wireReason);
                if (mode == Mode.FULL_WINDOW) {
                    assertEquals(33, observed.size);
                } else {
                    assertTrue(observed.size >= 42, "short close size " + observed.size);
                }
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    void closingInErrorHandlerPreservesProtectedClose(boolean netaServer, QuicVersion version) throws Exception {
        var notified = new CompletableFuture<Void>();
        ProtoInitializer initializer = context -> context.addLastDecoder(QuicInteropErrorObserver.observeQuicError(QuicConnectionCloseException.class, (ctx, error) -> {
            ctx.getChannel().closeNow();
            notified.complete(null);
        }));
        exchange(netaServer, version, false, initializer, (channel, manager, listener, client, socket, trace) -> {
            String reason = "停🙂".repeat(700);
            channel.closeWithError(QuicErrorCode.NO_ERROR, reason).get(4, TimeUnit.SECONDS);
            notified.get(4, TimeUnit.SECONDS);
            var observed = trace.close.get(4, TimeUnit.SECONDS);
            assertEquals(0x1c, observed.frame.getFrameType());
            assertEquals(0L, observed.frame.getErrorCode());
            String actual = observed.frame.getReasonPhrase();
            assertTrue(actual.getBytes(StandardCharsets.UTF_8).length > 1000);
            assertTrue(observed.size <= 1200);
            assertTrue(reason.startsWith(actual));
        });
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void peerCloseSkipsUnregisteredStreamAndNotifiesLiveStream(QuicVersion version) throws Exception {
        exchange(true, version, false, (channel, manager, listener, client, socket, trace) -> {
            QuicStreamChannel disposed = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            QuicStreamChannel live = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            SoContextService context = (SoContextService) channel.getContext();
            disposed.closeNow();
            assertNull(context.findChannel(disposed.getChannelId()));
            assertTrue(channel.getOpenStreams().contains(disposed.getStreamId()));

            var received = new CompletableFuture<Throwable>();
            live.subscribe(payload -> {
                if (payload.isInbound() && !payload.isSuccess()) {
                    received.complete(payload.getError());
                }
            });
            var closed = new CountDownLatch(2);
            channel.onClose(ignored -> closed.countDown());
            live.onClose(ignored -> closed.countDown());

            var staleNotification = new AtomicBoolean();
            Logger logger = Logger.getLogger(SoContextService.class.getName());
            Handler handler = new Handler() {
                @Override
                public void publish(LogRecord record) {
                    if (record.getMessage().equals("channel not found. channelId : " + disposed.getChannelId()) && record.getThrown() instanceof QuicConnectionCloseException) {
                        staleNotification.set(true);
                    }
                }

                @Override
                public void flush() {
                }

                @Override
                public void close() {
                }
            };

            logger.addHandler(handler);
            try {
                client.close();
                var error = assertInstanceOf(QuicConnectionCloseException.class, received.get(4, TimeUnit.SECONDS));
                assertEquals(QuicErrorCode.NO_ERROR, error.getErrorCode());
                assertTrue(closed.await(4, TimeUnit.SECONDS));
                assertFalse(staleNotification.get(), "connection close notified a stream that was already unregistered");
            } finally {
                logger.removeHandler(handler);
            }
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    void executorShutdownClosesConnectionAndStreams(boolean netaServer, QuicVersion version) throws Exception {
        exchange(netaServer, version, false, (channel, manager, listener, client, socket, trace) -> {
            QuicStreamChannel first = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            QuicStreamChannel second = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            CountDownLatch closed = new CountDownLatch(3);
            channel.onClose(ignored -> closed.countDown());
            first.onClose(ignored -> closed.countDown());
            second.onClose(ignored -> closed.countDown());
            SoContextService context = (SoContextService) channel.getContext();
            context.shutdown();
            channel.closeNow();
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertTrue(channel.isClose());
            assertTrue(first.isClose());
            assertTrue(second.isClose());
            assertNull(context.findChannel(channel.getChannelId()));
            assertNull(context.findChannel(first.getChannelId()));
            assertNull(context.findChannel(second.getChannelId()));
        });
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void closingListenerReleasesExpiryAndCredentials(QuicVersion version) throws Exception {
        exchange(true, version, false, (channel, manager, listener, client, socket, trace) -> {
            QuicPacketNumberTestSupport.simulateApplicationPtoBackoff(channel, 8);
            channel.closeWithError(QuicErrorCode.NO_ERROR, "停🙂".repeat(700)).get(4, TimeUnit.SECONDS);
            var received = trace.close.get(4, TimeUnit.SECONDS);
            assertEquals(0x1c, received.frame.getFrameType());
            assertEquals(0, received.frame.getErrorCode());
            String reason = received.frame.getReasonPhrase();
            assertTrue(reason.getBytes(StandardCharsets.UTF_8).length > 1000);
            assertTrue("停🙂".repeat(700).startsWith(reason));
            Future<?> expiry = QuicCleanupPeerSupport.awaitEstablishedClosingExpiry(channel, listener);
            QuicCleanupPeerSupport.assertListenerResources(listener, true);
            listener.close().get(4, TimeUnit.SECONDS);
            QuicCleanupPeerSupport.assertListenerResources(listener, false);
            assertTrue(expiry.isCancelled(), "listener close must cancel the established connection's pending expiry");
        });
    }

    private interface Check {
        void verify(QuicChannel channel, NetManager manager, NetListen listener, QuicClientConnection client, CloseSocket socket, CloseTrace trace) throws Exception;
    }

    private void exchange(boolean netaServer, QuicVersion version, boolean longCid, Check check) throws Exception {
        exchange(netaServer, version, longCid, ctx -> {
        }, check);
    }

    private void exchange(boolean netaServer, QuicVersion version, boolean longCid, ProtoInitializer initializer, Check check) throws Exception {
        var settings = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        var connected = new CompletableFuture<QuicChannel>();
        if (longCid) {
            settings.setConnectionIdLength(20);
        }
        var trace = new CloseTrace();
        var manager = new NetManager();
        try (var socket = new CloseSocket()) {
            QuicClientConnection client = null;
            ServerConnector server = null;
            try {
                QuicChannel channel;
                NetListen listener = null;
                if (netaServer) {
                    listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, settings);
                    KwikEndpoints.onConnection(listener, connected::complete);
                    client = KwikEndpoints.client(listener.getListenPort(), version).socketFactory(dst -> socket).logger(trace).build();
                    client.connect();
                    channel = connected.get(5, TimeUnit.SECONDS);
                } else {
                    server = KwikEndpoints.server(socket, version, trace);
                    server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    });
                    server.start();
                    channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), initializer, settings).get(5, TimeUnit.SECONDS);
                }
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                check.verify(channel, manager, listener, client, socket, trace);
            } finally {
                if (client != null) {
                    client.close();
                }
                if (server != null) {
                    server.close();
                }
            }
        } finally {
            manager.shutdown();
        }
    }

    private static byte[] initial(QuicVersion version, byte[] dcid, byte[] scid, int size) {
        ByteBuffer packet = ByteBuffer.allocate(size);
        boolean v2 = version == QuicVersion.V2;
        packet.put((byte) (v2 ? 0xd0 : 0xc0)).putInt(v2 ? 0x6b3343cf : 1);
        packet.put((byte) dcid.length).put(dcid).put((byte) scid.length).put(scid).put((byte) 0);
        packet.putShort((short) (0x4000 | (packet.remaining() - 2)));
        return packet.array();
    }

    private static final class CloseSocket extends DatagramSocket {
        volatile boolean               observeClose;
        volatile int                   dropsRemaining;
        final    BlockingQueue<byte[]> closes = new LinkedBlockingQueue<>();

        void probe(InetSocketAddress target, byte[]... packets) throws IOException {
            ByteBuffer datagram = ByteBuffer.allocate(1200);
            for (byte[] packet : packets) {
                datagram.put(packet);
            }
            send(new DatagramPacket(datagram.array(), datagram.position(), target));
        }

        void expectSilence(InetSocketAddress target, byte[]... packets) throws Exception {
            probe(target, packets);
            assertNull(closes.poll(100, TimeUnit.MILLISECONDS));
        }

        CloseSocket() throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void receive(DatagramPacket packet) throws IOException {
            int capacity = packet.getLength();
            while (true) {
                packet.setLength(capacity);
                super.receive(packet);
                int offset = packet.getOffset();
                if (!observeClose || packet.getLength() <= 1000 || (packet.getData()[offset] & 0x80) != 0) {
                    return;
                }
                byte[] data = Arrays.copyOfRange(packet.getData(), offset, offset + packet.getLength());
                closes.add(data);
                if (dropsRemaining == 0) {
                    return;
                }
                dropsRemaining--;
            }
        }
    }

    private static final class CloseTrace extends NullLogger {
        volatile      byte[]                  destinationId;
        private final KwikTransportCloseTrace wire = new KwikTransportCloseTrace();

        @Override
        public void decrypted(String label, byte[] payload) {
            wire.decrypted(label, payload);
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            for (var packet : packets) {
                if (packet instanceof ShortHeaderPacket)
                    destinationId = packet.getDestinationConnectionId();
            }
        }

        final CompletableFuture<ObservedClose> close = new CompletableFuture<>();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            Long trigger = wire.takeTrigger();
            if (packet instanceof ShortHeaderPacket) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof ConnectionCloseFrame closing) {
                        close.complete(new ObservedClose(closing, packet.getSize(), trigger));
                    }
                }
            }
        }
    }

    private record ObservedClose(ConnectionCloseFrame frame, int size, Long trigger) {

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ObservedClose other && Objects.equals(this.frame, other.frame) && this.size == other.size && Objects.equals(this.trigger, other.trigger);
        }

        @Override
        public int hashCode() {
            int hash = Objects.hashCode(this.frame);
            hash = 31 * hash + Integer.hashCode(this.size);
            return 31 * hash + Objects.hashCode(this.trigger);
        }

        @Override
        public String toString() {
            return "ObservedClose[frame=" + this.frame + ", size=" + this.size + "]";
        }
    }
}
