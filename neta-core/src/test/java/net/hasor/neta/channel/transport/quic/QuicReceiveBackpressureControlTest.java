/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicReceiveBackpressureControlTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void connectionCallbackCanStopBeforeNextFragment(boolean stop) throws Throwable {
        try (Fixture fixture = new Fixture(ctx -> {
        }, true, QuicChannelMode.CHANNEL)) {
            fixture.context.initChannel(fixture.channel, true);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            CompletableFuture<Void> finished = new CompletableFuture<>();
            ByteArrayOutputStream received = new ByteArrayOutputStream();
            fixture.channel.subscribe(event -> {
                if (event.getData() instanceof QuicMessage message) {
                    try {
                        received.writeBytes(message.content().asByteArray());
                        if (!message.isFin()) {
                            entered.countDown();
                            assertTrue(resume.await(3, TimeUnit.SECONDS));
                            if (!stop) {
                                return;
                            }
                            fixture.channel.sendStop(message.streamId(), 123).get(3, TimeUnit.SECONDS);
                        }
                        finished.complete(null);
                    } catch (Throwable failure) {
                        finished.completeExceptionally(failure);
                    } finally {
                        message.release();
                    }
                }
            });
            byte[] data = { 1, 2 };
            try {
                fixture.transport.dispatchReceivedFrames(100, QuicDataFrames.encodeStream(1, 0, data, 0, 1, false));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                fixture.transport.dispatchReceivedFrames(101, QuicDataFrames.encodeStream(1, 1, data, 1, 1, true));
                assertEquals(1, fixture.transport.releasedReceiveCredit(), "second fragment must wait for the callback");
            } finally {
                resume.countDown();
            }
            finished.get(3, TimeUnit.SECONDS);
            fixture.channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertArrayEquals(stop ? new byte[] { 1 } : data, received.toByteArray());
            assertEquals(2, fixture.transport.releasedReceiveCredit());
            assertEquals(0, fixture.transport.retainedReassemblers());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "stop", "reset", "close", "concurrent" })
    void pendingStreamDataIsSettledWhenReceiveDirectionStops(String action) throws Throwable {
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        AtomicReference<ProtoRcvQueue<QuicMessage>> input = new AtomicReference<>();
        CompletableFuture<Throwable> reset = new CompletableFuture<>();
        ProtoInitializer initializer = build -> {
            if (!(build.getChannel() instanceof QuicStreamChannel)) {
                return;
            }
            build.addLastDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
                while (source.hasMore() && destination.hasSlot()) {
                    destination.offerMessage(source.takeMessage());
                }
                return ProtoStatus.Next;
            });
            build.addLastDecoder("hold", limits, new ProtoHandler<QuicMessage, QuicMessage>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                    input.set(source);
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable cause, ProtoExceptionHolder holder) {
                    reset.complete(cause);
                    return ProtoStatus.Next;
                }
            });
        };
        try (Fixture fixture = new Fixture(initializer, true)) {
            QuicChannelAsync transport = fixture.transport;
            QuicChannel channel = fixture.channel;
            QuicStreamChannel stream = transport.newStreamChannel(0).get(3, TimeUnit.SECONDS);

            deliver(transport, 100, 0, 1);
            deliver(transport, 101, 1, 2);
            assertTrue(stream.isReadBackpressured(), "two queue slots should be occupied");
            deliver(transport, 102, 2, 3, true);

            assertFalse(stream.isClose(), "accepted in-flight bytes must be held while the pipeline is full");
            assertEquals(2, transport.releasedReceiveCredit(), "buffered bytes must not grant new connection credit");

            assertEquals(java.util.Set.of(0L), channel.getOpenStreams());
            assertEquals(1, transport.retainedReassemblers(), "undelivered stream bytes must remain owned by the connection");
            if (action.equals("close")) {
                transport.close();
                assertEquals(0, transport.retainedReassemblers(), "closing a connection must discard held receive buffers");
                return;
            }
            if (action.equals("stop")) {
                channel.sendStop(0, 0).get(3, TimeUnit.SECONDS);
                assertEquals(0, transport.retainedReassemblers(), "STOP_SENDING must discard undelivered buffers");
            }
            byte[] resetFrame = { QuicFrameType.RESET_STREAM, 0, 0, 3 };
            if (action.equals("concurrent")) {
                java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
                CompletableFuture<Void> stop = CompletableFuture.runAsync(() -> {
                    try {
                        start.await();
                        channel.sendStop(0, 0).get(3, TimeUnit.SECONDS);
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                CompletableFuture<Void> receiveReset = CompletableFuture.runAsync(() -> {
                    try {
                        start.await();
                        transport.dispatchReceivedFrames(103, resetFrame);
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(failure);
                    }
                });
                start.countDown();
                CompletableFuture.allOf(stop, receiveReset).get(3, TimeUnit.SECONDS);
            } else {
                transport.dispatchReceivedFrames(103, resetFrame);
            }
            assertEquals(0, transport.retainedReassemblers(), "RESET_STREAM must discard undelivered buffers");
            assertEquals(3, transport.releasedReceiveCredit(), "final size settles the remaining connection credit");
            assertInstanceOf(QuicStreamResetException.class, reset.get(3, TimeUnit.SECONDS));

            ByteArrayOutputStream delivered = new ByteArrayOutputStream();
            QuicMessage first = input.get().takeMessage();
            assertNotNull(first);
            delivered.writeBytes(first.content().asByteArray());
            first.release();
            Thread.sleep(30);
            QuicMessage second = input.get().takeMessage();
            if (second != null) {
                delivered.writeBytes(second.content().asByteArray());
                second.release();
            }
            Thread.sleep(30);
            assertNull(input.get().takeMessage(), "stopped or reset bytes must not reappear on resume");
            assertArrayEquals(new byte[] { 1, 2 }, delivered.toByteArray(), "only the bytes already admitted to the pipeline may remain");
        }
    }

    @ParameterizedTest
    @ValueSource(longs = { 0, 3 })
    void stopWithBufferedFinSettlesCreditAndIgnoresLateStreamData(long streamId) throws Throwable {
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        ProtoInitializer initializer = build -> {
            if (!(build.getChannel() instanceof QuicStreamChannel)) {
                return;
            }
            build.addLastDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
                while (source.hasMore() && destination.hasSlot()) {
                    destination.offerMessage(source.takeMessage());
                }
                return ProtoStatus.Next;
            });
            build.addLastDecoder("hold", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> ProtoStatus.Next);
        };
        try (Fixture fixture = new Fixture(initializer, true)) {
            QuicChannelAsync transport = fixture.transport;
            QuicStreamChannel stream = transport.newStreamChannel(streamId).get(3, TimeUnit.SECONDS);
            for (int i = 0; i < 3; i++) {
                byte[] data = { (byte) (i + 1) };
                transport.dispatchReceivedFrames(200 + i, QuicDataFrames.encodeStream(streamId, i, data, 0, 1, i == 2));
            }
            assertTrue(stream.isReadBackpressured());
            assertTrue(fixture.channel.getOpenStreams().contains(streamId));
            fixture.channel.sendStop(streamId, 0).get(3, TimeUnit.SECONDS);

            synchronized (transport) {
                assertEquals(3, transport.releasedReceiveCredit(), "known FIN final size settles credit without a RESET");
            }
            assertEquals(streamId == 0, fixture.channel.getOpenStreams().contains(streamId), "only a bidirectional stream with an open send side remains active");
            assertEquals(0, transport.retainedReassemblers());
            transport.dispatchReceivedFrames(204, QuicDataFrames.encodeStream(streamId, 1, new byte[] { 2 }, 0, 1, false));
            assertEquals(0, transport.retainedReassemblers(), "late duplicate reopened a finished receive direction");
            assertEquals(3, transport.releasedReceiveCredit());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void stopDuringInFlightDeliveryDoesNotReleaseCreditTwice(boolean shutdownInput) throws Throwable {
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        CountDownLatch callbackDrained = new CountDownLatch(1);
        CountDownLatch stopStarted = new CountDownLatch(1);
        ProtoInitializer initializer = build -> {
            if (!(build.getChannel() instanceof QuicStreamChannel)) {
                return;
            }
            build.addLastDecoder("blocking-receive", new ProtoHandler<QuicMessage, QuicMessage>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                    callbackEntered.countDown();
                    try {
                        if (!releaseCallback.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("receive callback was not released");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    while (source.hasMore()) {
                        source.takeMessage().release();
                    }
                    callbackDrained.countDown();
                    return ProtoStatus.Next;
                }
            });
        };
        try (Fixture fixture = new Fixture(initializer, true)) {
            QuicChannelAsync transport = fixture.transport;
            QuicStreamChannel child = transport.newStreamChannel(0).get(3, TimeUnit.SECONDS);
            // The FIN fixes final size at 3 while offset 1 remains missing.
            deliver(transport, 300, 2, 3, true);
            CompletableFuture<Void> receiving = CompletableFuture.runAsync(() -> deliver(transport, 301, 0, 1));
            try {
                assertTrue(callbackEntered.await(3, TimeUnit.SECONDS), "receive callback was not entered");
                CompletableFuture<Void> stopping = CompletableFuture.runAsync(() -> {
                    try {
                        stopStarted.countDown();
                        if (shutdownInput) {
                            child.shutdownInput().get(3, TimeUnit.SECONDS);
                            assertEquals(0, callbackDrained.getCount(), "input shutdown overtook an admitted callback");
                        } else {
                            fixture.channel.sendStop(0, 0).get(3, TimeUnit.SECONDS);
                        }
                    } catch (Exception failure) {
                        throw new IllegalStateException(failure);
                    }
                });
                if (shutdownInput) {
                    assertTrue(stopStarted.await(3, TimeUnit.SECONDS));
                    assertFalse(stopping.isDone());
                    releaseCallback.countDown();
                }
                stopping.get(3, TimeUnit.SECONDS);
                synchronized (transport) {
                    assertEquals(3, transport.releasedReceiveCredit(), "STOP settles the known final size while delivery is in flight");
                }
                releaseCallback.countDown();
                receiving.get(3, TimeUnit.SECONDS);
                synchronized (transport) {
                    assertEquals(3, transport.releasedReceiveCredit(), "in-flight delivery must not release credit a second time");
                }
            } finally {
                releaseCallback.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void receiveOnlyStreamRetiresAfterDeferredPeerFin(boolean closeDuringEof) throws Throwable {
        CompletableFuture<CompletableFuture<Void>> deferred = new CompletableFuture<>();
        ProtoInitializer initializer = build -> {
            if (build.getChannel() instanceof QuicStreamChannel) {
                build.addLastDecoder("defer-eof", new ProtoHandler<QuicMessage, QuicMessage>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                        while (source.hasMore()) {
                            source.takeMessage().release();
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent input) {
                            assertFalse(input.isLocal());
                            assertTrue(deferred.complete(input.defer()));
                        }
                        return true;
                    }
                });
            }
        };
        try (Fixture fixture = new Fixture(initializer, true)) {
            QuicStreamChannel child = fixture.transport.newStreamChannel(3).get(3, TimeUnit.SECONDS);
            byte[] fin = QuicDataFrames.encodeStream(3, 0, new byte[0], 0, 0, true);
            fixture.transport.dispatchReceivedFrames(101, fin);
            CompletableFuture<Void> completion = deferred.get(3, TimeUnit.SECONDS);
            fixture.transport.dispatchReceivedFrames(102, fin);
            assertTrue(fixture.channel.getOpenStreams().contains(3L));
            assertFalse(child.isClose());
            if (closeDuringEof) {
                child.closeNow();
            } else {
                completion.complete(null);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while ((!child.isClose() || fixture.channel.getOpenStreams().contains(3L)) && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(child.isClose());
            assertFalse(fixture.channel.getOpenStreams().contains(3L));
        }
    }

    private static void deliver(QuicChannelAsync transport, long packet, long offset, int value) {
        deliver(transport, packet, offset, value, false);
    }

    private static void deliver(QuicChannelAsync transport, long packet, long offset, int value, boolean fin) {
        byte[] data = { (byte) value };
        transport.dispatchReceivedFrames(packet, QuicDataFrames.encodeStream(0, offset, data, 0, data.length, fin));
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService context = WriteRetryTestHelper.createContextService();
        final DatagramChannel  local   = DatagramChannel.open();
        final DatagramChannel  peer    = DatagramChannel.open();
        final QuicChannelAsync transport;
        final QuicChannel      channel;
        QuicApplicationKeys peerKeys;

        Fixture(ProtoInitializer initializer, boolean tls) throws Throwable {
            this(initializer, tls, QuicChannelMode.STREAM);
        }

        Fixture(ProtoInitializer initializer, boolean tls, QuicChannelMode mode) throws Throwable {
            QuicSoConfig config = new QuicSoConfig().setStreamMode(mode);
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
