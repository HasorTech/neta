/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.logging.StreamHandler;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicStreamInitializationTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void lateResetAfterBidirectionalIdleClose(boolean ackFirst) throws Throwable {
        try (Fixture fixture = new Fixture(context -> {
        }, true)) {
            fixture.transport.getSoConfig().setStreamIdleTimeoutMs(300);
            QuicStreamChannel stream = fixture.channel.newBidiStreamSync();
            CompletableFuture<Throwable> failure = new CompletableFuture<>();
            CountDownLatch closed = new CountDownLatch(1);
            stream.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, message -> failure.complete(message.getError()));
            stream.onClose(ignored -> closed.countDown());
            stream.sendRawData(new byte[] { 1 }).get(3, TimeUnit.SECONDS);

            assertInstanceOf(QuicIdleTimeoutException.class, failure.get(5, TimeUnit.SECONDS));
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertNull(fixture.context.findChannel(stream.getChannelId()));
            assertSame(stream, fixture.channel.findStream(0));

            // Delay the peer's response to STOP_SENDING until the application channel is gone.
            byte[] localReset = { QuicFrameType.RESET_STREAM, 0, 0, 1 };
            if (ackFirst) {
                fixture.transport.acknowledgeStreamOutput(localReset);
                assertSame(stream, fixture.channel.findStream(0));
            }

            Logger logger = Logger.getLogger(SoContextService.class.getName());
            ByteArrayOutputStream errors = new ByteArrayOutputStream();
            StreamHandler handler = new StreamHandler(errors, new SimpleFormatter());
            handler.setFilter(record -> (record.getThrown() instanceof QuicStreamResetException || record.getThrown() instanceof QuicStopSendingException) && record.getMessage().endsWith("channelId : " + stream.getChannelId()));
            logger.addHandler(handler);
            try {
                // STOP_SENDING can resolve the stream just before the child unregisters.
                fixture.context.notifySndChannelException(stream, new QuicStopSendingException(0, stream.getStreamId()));

                // The peer abandoned five bytes. The closed stream still consumes connection credit.
                fixture.transport.dispatchReceivedFrames(100, new byte[] { QuicFrameType.RESET_STREAM, 0, 0, 5 });
            } finally {
                logger.removeHandler(handler);
                handler.close();
            }
            assertEquals("", errors.toString());

            // Both directions must finish before the stream is retired.
            assertEquals(5, fixture.transport.getFlowControl().getConnectionBytesReceived());
            if (!ackFirst) {
                assertSame(stream, fixture.channel.findStream(0));
                fixture.transport.acknowledgeStreamOutput(localReset);
            }
            assertNull(fixture.channel.findStream(0));
            assertFalse(fixture.channel.getOpenStreams().contains(0L));
            assertEquals(4, fixture.channel.newBidiStreamSync().getStreamId());
        }
    }

    @Test
    void opensBothStreamDirectionsSynchronously() throws Throwable {
        try (Fixture fixture = new Fixture(context -> {
        })) {
            assertEquals(0, fixture.channel.newBidiStreamSync().getStreamId());
            assertEquals(2, fixture.channel.newUniStreamSync().getStreamId());
        }
    }

    @Test
    void synchronousOpenTimesOutWhileInitializingAndClosesLateStream() throws Throwable {
        var started = new CompletableFuture<QuicStreamChannel>();
        var release = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream && stream.getStreamId() == 0) {
                started.complete(stream);
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        })) {
            fixture.transport.getSoConfig().setStreamConnectionTimeoutMs(1000);
            var opening = CompletableFuture.runAsync(() -> assertThrows(SocketTimeoutException.class, fixture.channel::newBidiStreamSync));
            var closed = new CompletableFuture<Void>();
            try {
                started.get(3, TimeUnit.SECONDS).onClose(stream -> closed.complete(null));
                opening.get(3, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            closed.get(3, TimeUnit.SECONDS);
            assertEquals(4, fixture.channel.newBidiStreamSync().getStreamId());
        }
    }

    @Test
    void anotherStreamCanOpenWhileInitializerIsWaiting() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream && stream.getStreamId() == 0) {
                entered.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS), "initializer was not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture fixture = new Fixture(initializer)) {
            var opening = CompletableFuture.supplyAsync(() -> fixture.transport.newStreamChannel(0));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                var other = CompletableFuture.supplyAsync(() -> fixture.transport.newStreamChannel(4));
                assertEquals(4, other.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS).getStreamId());
            } finally {
                release.countDown();
            }
            assertEquals(0, opening.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS).getStreamId());
        }
    }

    @Test
    void duplicateOpenFailsWhileFirstInitializerWaits() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger initializations = new AtomicInteger();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                initializations.incrementAndGet();
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(initializer)) {
            CompletableFuture<Future<QuicStreamChannel>> first = CompletableFuture.supplyAsync(() -> f.transport.newStreamChannel(0));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                CompletableFuture<Future<QuicStreamChannel>> second = CompletableFuture.supplyAsync(() -> f.transport.newStreamChannel(0));
                Future<QuicStreamChannel> duplicate = second.get(1, TimeUnit.SECONDS);
                assertThrows(ExecutionException.class, () -> duplicate.get(1, TimeUnit.SECONDS));
                assertEquals(1, initializations.get());
            } finally {
                release.countDown();
            }
            assertNotNull(first.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void connectionCloseDoesNotWaitForStreamInitializer() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(initializer)) {
            CompletableFuture<Future<QuicStreamChannel>> opening = CompletableFuture.supplyAsync(() -> f.transport.newStreamChannel(0));
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> {
                    try {
                        f.transport.close();
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                closing.get(1, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            Future<QuicStreamChannel> result = opening.get(3, TimeUnit.SECONDS);
            assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
            assertNull(f.transport.findStream(0));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "stream", "boundary", "reset", "overflow" })
    void receivedFramesDoNotWaitForLocalStreamInitializer(String action) throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<byte[]> data = new CompletableFuture<>();
        CompletableFuture<Throwable> reset = new CompletableFuture<>();
        AtomicBoolean closedAtReset = new AtomicBoolean();
        AtomicInteger resetCount = new AtomicInteger();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel stream) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder("receive", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> destination) {
                        while (source.hasMore()) {
                            ByteBuf next = source.takeMessage();
                            if (next.readableBytes() > 0) {
                                data.complete(next.asByteArray());
                            }
                            next.release();
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext ctx, Throwable error, ProtoExceptionHolder holder) {
                        closedAtReset.set(stream.isInputClosed());
                        resetCount.incrementAndGet();
                        reset.complete(error);
                        return ProtoStatus.Next;
                    }
                });
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(initializer, true)) {
            CompletableFuture<Future<QuicStreamChannel>> opening = CompletableFuture.supplyAsync(() -> f.channel.newBidiStreamAsync());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                byte[] payload = action.equals("overflow") ? new byte[65] : action.equals("boundary") ? new byte[64] : new byte[] { 7, 8, 9 };
                byte[] frame = action.equals("reset") ? new byte[] { QuicFrameType.RESET_STREAM, 0, 42, 0 } : QuicDataFrames.encodeStream(0, 0, payload, 0, payload.length, action.equals("stream") || action.equals("boundary"));
                CompletableFuture<Void> received = CompletableFuture.runAsync(() -> f.transport.dispatchReceivedFrames(100, frame));
                received.get(1, TimeUnit.SECONDS);
                if (action.equals("overflow")) {
                    assertTrue(f.transport.isClosed(), "Data beyond advertised receive credit must close the connection");
                }
            } finally {
                release.countDown();
            }
            if (action.equals("overflow")) {
                assertThrows(ExecutionException.class, () -> opening.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            } else {
                QuicStreamChannel stream = opening.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
                if (action.equals("stream") || action.equals("boundary")) {
                    assertArrayEquals(action.equals("boundary") ? new byte[64] : new byte[] { 7, 8, 9 }, data.get(3, TimeUnit.SECONDS));
                } else {
                    assertInstanceOf(QuicStreamResetException.class, reset.get(3, TimeUnit.SECONDS));
                    assertTrue(closedAtReset.get());
                    assertTrue(stream.isInputClosed());
                    assertFalse(stream.isOutputClosed());
                    f.transport.dispatchReceivedFrames(101, new byte[] { QuicFrameType.RESET_STREAM, 0, 42, 0 });
                    f.transport.dispatchReceivedFrames(102, QuicDataFrames.encodeStream(0, 0, new byte[0], 0, 0, true));
                    assertEquals(1, resetCount.get());
                }
            }
        }
    }

    @Test
    void pendingOverlappingOutOfOrderStreamFramesAreDeliveredOnce() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<byte[]> data = new CompletableFuture<>();
        AtomicInteger deliveries = new AtomicInteger();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder("receive", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> destination) {
                        while (source.hasMore()) {
                            ByteBuf next = source.takeMessage();
                            if (next.readableBytes() > 0) {
                                deliveries.incrementAndGet();
                                data.complete(next.asByteArray());
                            }
                            next.release();
                        }
                        return ProtoStatus.Next;
                    }
                });
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(initializer, true)) {
            CompletableFuture<Future<QuicStreamChannel>> opening = CompletableFuture.supplyAsync(() -> f.channel.newBidiStreamAsync());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                byte[] tail = QuicDataFrames.encodeStream(0, 2, new byte[] { 3, 4, 5 }, 0, 3, true);
                byte[] prefix = QuicDataFrames.encodeStream(0, 0, new byte[] { 1, 2, 3 }, 0, 3, false);
                CompletableFuture<Void> input = CompletableFuture.runAsync(() -> {
                    f.transport.dispatchReceivedFrames(100, tail);
                    f.transport.dispatchReceivedFrames(101, prefix);
                    f.transport.dispatchReceivedFrames(102, tail);
                });
                input.get(1, TimeUnit.SECONDS);
                assertFalse(f.transport.isClosed());
            } finally {
                release.countDown();
            }
            assertNotNull(opening.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 1, 2, 3, 4, 5 }, data.get(3, TimeUnit.SECONDS));
            Thread.sleep(100);
            assertEquals(1, deliveries.get(), "Overlapping retransmission produced duplicate application bytes");
        }
    }

    @Test
    void connectionCloseDuringPendingStreamInputDoesNotWaitForInitializer() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Initializer was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(initializer, true)) {
            CompletableFuture<Future<QuicStreamChannel>> opening = CompletableFuture.supplyAsync(() -> f.channel.newBidiStreamAsync());
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                byte[] data = QuicDataFrames.encodeStream(0, 0, new byte[] { 1 }, 0, 1, false);
                CompletableFuture<Void> input = CompletableFuture.runAsync(() -> f.transport.dispatchReceivedFrames(100, data));
                input.get(1, TimeUnit.SECONDS);
                CompletableFuture<Void> close = CompletableFuture.runAsync(() -> {
                    try {
                        f.transport.close();
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                close.get(1, TimeUnit.SECONDS);
            } finally {
                release.countDown();
            }
            assertThrows(ExecutionException.class, () -> opening.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            assertNull(f.transport.findStream(0));
        }
    }

    @Test
    void failedPipelineInitializationRollsBackChannelRegistration() throws Throwable {
        AtomicReference<Long> failedChannelId = new AtomicReference<>();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicStreamChannel) {
                context.addLast(new QuicMessageByteBufDuplex());
                context.addLastDecoder("broken", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public void onInit(String name, int poolSize, ProtoContext context) {
                        failedChannelId.set(context.getChannel().getChannelId());
                        throw new IllegalStateException("deliberate stream initialization failure");
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> destination) {
                        return ProtoStatus.Next;
                    }
                });
            }
        };
        try (Fixture f = new Fixture(initializer)) {
            assertThrows(ExecutionException.class, () -> f.transport.newStreamChannel(0).get(3, TimeUnit.SECONDS));
            assertNull(f.transport.findStream(0));
            assertNotNull(failedChannelId.get());
            assertNull(f.context.findChannel(failedChannelId.get()), "Failed channel remains registered");
            assertThrows(ExecutionException.class, () -> f.transport.newStreamChannel(0).get(3, TimeUnit.SECONDS));
        }
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService context = WriteRetryTestHelper.createContextService();
        final DatagramChannel  local   = DatagramChannel.open();
        final DatagramChannel  peer    = DatagramChannel.open();
        final QuicChannelAsync transport;
        final QuicChannel      channel;
        QuicApplicationKeys peerKeys;

        Fixture(ProtoInitializer initializer) throws Throwable {
            this(initializer, false);
        }

        Fixture(ProtoInitializer initializer, boolean tls) throws Throwable {
            QuicSoConfig config = new QuicSoConfig();
            if (tls) {
                config.setSslConfig(QuicTlsTestSupport.clientConfig());
                config.setTpInitialMaxStreamDataBidiLocal(64);
            }
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.configureBlocking(false);
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            if (tls) {
                peerKeys = finishTls(handshake);
            } else {
                QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
                response.scid = new byte[8];
                response.payload = new byte[0];
                handshake.processClientInitialResponse(response);
            }
            transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, initializer, null, handshake);
            channel = new QuicChannel(transport);
        }

        private QuicApplicationKeys finishTls(QuicAsyncChannelHandshake handshake) throws Exception {
            QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            byte[] serverCid = new byte[8];
            ByteBuffer received = ByteBuffer.allocate(2048);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (peer.receive(received) == null && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(received.position() > 0, "Missing client Initial");
            byte[] wire = Arrays.copyOf(received.array(), received.position());
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(wire, 0, wire.length);
            byte[][] secrets = QuicCrypto.deriveInitialSecrets(initial.dcid, QuicVersion.V1);
            byte[][] keys = QuicCrypto.derivePacketKeys(secrets[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, initial, keys[0], keys[1], keys[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(initial.payload, 0);
            byte[] hello = Arrays.copyOfRange(initial.payload, (int) crypto[1], (int) (crypto[1] + crypto[2]));
            server.setConnectionIds(serverCid, initial.dcid);
            assertTrue(server.processClientHello(hello));
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = serverCid;
            response.payload = QuicControlFrames.buildCryptoFrame(0, server.getServerHelloBytes());
            assertTrue(handshake.processClientInitialResponse(response));
            response.payload = QuicControlFrames.buildCryptoFrame(0, server.getHandshakeBytes());
            assertTrue(handshake.processClientHandshakeResponse(response));
            server.verifyClientFinished(handshake.getTlsEngine().clientHandshakeFlight());
            QuicApplicationKeys app = new QuicApplicationKeys(QuicVersion.V1, server.getClientAppTrafficSecret(), server.getServerAppTrafficSecret(), System::nanoTime, new QuicAeadUsage());
            server.discardApplicationKeys();
            app.confirmHandshake();
            byte[] done = app.encrypt(handshake.getLocalCid(), 0, QuicControlFrames.buildHandshakeDoneFrame(), 100);
            assertNotNull(handshake.decrypt1RttPacket(done, 0, done.length));
            assertTrue(handshake.processHandshakeDone());
            return app;
        }

        @Override
        public void close() throws Exception {
            try {
                transport.close();
                if (peerKeys != null) {
                    peerKeys.destroy();
                }
            } finally {
                local.close();
                peer.close();
                context.shutdown();
            }
        }
    }
}
