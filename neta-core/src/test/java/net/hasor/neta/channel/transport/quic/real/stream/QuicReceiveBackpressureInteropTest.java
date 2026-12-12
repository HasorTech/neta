/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.*;

class QuicReceiveBackpressureInteropTest {

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void multiplexedStreamsResumeFairly(QuicVersion version) throws Exception {
        CompletableFuture<NetChannel> filled = new CompletableFuture<>();
        AtomicReference<ProtoRcvQueue<QuicMessage>> pending = new AtomicReference<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        ProtoInitializer pipeline = build -> {
            build.addLastDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
                while (source.hasMore() && destination.hasSlot()) {
                    destination.offerMessage(source.takeMessage());
                }
                return ProtoStatus.Next;
            });
            build.addLastDecoder("hold", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
                pending.set(source);
                if (source.queueSize() == limits.getRcvSlotSize()) {
                    filled.complete((NetChannel) context.getChannel());
                }
                return ProtoStatus.Next;
            });
        };
        var settings = KwikEndpoints.config(version, true);
        var manager = new NetManager();
        var sender = Executors.newSingleThreadExecutor();
        QuicClientConnection peer = null;
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), pipeline, settings);
            peer = KwikEndpoints.client(listener.getListenPort(), version).build();
            peer.connect();
            var firstStream = peer.createStream(true);
            var secondStream = peer.createStream(true);
            var sent = sender.submit(() -> {
                try (var first = firstStream.getOutputStream(); var second = secondStream.getOutputStream()) {
                    for (int i = 0; i < 20; i++) {
                        sendByte(first, 15);
                        sendByte(second, 15);
                    }
                }
                return null;
            });
            NetChannel channel = filled.get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!channel.isReadBackpressured() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(channel.isReadBackpressured());
            Thread.sleep(400);
            int first = 0, second = 0;
            int firstFin = 0, secondFin = 0;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((first + second < 40 || firstFin + secondFin < 2) && System.nanoTime() < deadline) {
                QuicMessage message = pending.get().takeMessage();
                if (message == null) {
                    Thread.sleep(5);
                } else {
                    int size = message.content() == null ? 0 : message.content().readableBytes();
                    if (message.streamId() == 0) {
                        first += size;
                        firstFin += message.isFin() ? 1 : 0;
                    } else if (message.streamId() == 4) {
                        second += size;
                        secondFin += message.isFin() ? 1 : 0;
                    }
                    message.release();
                    assertTrue(first < 15 || second > 0, "The first stream monopolized the resumed pipeline");
                    assertTrue(second < 15 || first > 0, "The second stream monopolized the resumed pipeline");
                }
            }
            sent.get(3, TimeUnit.SECONDS);
            assertEquals(20, first);
            assertEquals(20, second);
            assertEquals(1, firstFin);
            assertEquals(1, secondFin);
            assertFalse(channel.isClose());
        } finally {
            if (peer != null) {
                peer.close();
            }
            sender.shutdownNow();
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void clientPreservesBytesWhenStreamPipelineFills(QuicVersion version) throws Exception {
        CompletableFuture<NetChannel> filled = new CompletableFuture<>();
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        AtomicReference<ProtoRcvQueue<QuicMessage>> pending = new AtomicReference<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(3);
        ProtoInitializer pipeline = ProtoHelper.typed(QuicMessage.class, QuicMessage.class, limits).nextDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
            while (source.hasMore() && destination.hasSlot()) {
                destination.offerMessage(source.takeMessage());
            }
            return ProtoStatus.Next;
        }).nextDecoder("hold", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
            pending.set(source);
            if (source.queueSize() == limits.getRcvSlotSize()) {
                filled.complete((NetChannel) context.getChannel());
            }
            return ProtoStatus.Next;
        }).nextDecoder(new ProtoHandler<QuicMessage, QuicMessage>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable cause, ProtoExceptionHolder holder) {
                error.complete(cause);
                return ProtoStatus.Next;
            }
        }).build();
        var manager = new NetManager();
        var sent = new CompletableFuture<Void>();
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0)); var server = KwikEndpoints.server(socket, version)) {
            server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                @Override
                public void acceptPeerInitiatedStream(QuicStream stream) {
                    try {
                        assertEquals(1, stream.getInputStream().read());
                        sendThirty(stream);
                        sent.complete(null);
                    } catch (Exception | AssertionError failure) {
                        sent.completeExceptionally(failure);
                    }
                }
            });
            server.start();
            var config = KwikEndpoints.config(version, false).setStreamMode(QuicChannelMode.STREAM);
            QuicChannel channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), context -> {
                if (context.getChannel() instanceof QuicStreamChannel) {
                    pipeline.config(context);
                }
            }, config).get(5, TimeUnit.SECONDS);
            channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS).sendRawData(new byte[] { 1 }).get(3, TimeUnit.SECONDS);
            NetChannel stream = filled.get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!stream.isReadBackpressured() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(stream.isReadBackpressured());
            Thread.sleep(300);
            assertFalse(stream.isClose());
            int bytes = 0;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (bytes < 30 && System.nanoTime() < deadline) {
                QuicMessage buffer = pending.get().takeMessage();
                if (buffer == null) {
                    Thread.sleep(5);
                } else {
                    bytes += buffer.content().readableBytes();
                    buffer.release();
                }
            }
            sent.get(3, TimeUnit.SECONDS);
            assertEquals(30, bytes);
            assertFalse(error.isDone());
        } finally {
            manager.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = QuicVersion.class, names = { "V1", "V2" })
    void fullStreamPipelinePreservesAlreadyAdmittedBytes(QuicVersion version) throws Exception {
        CompletableFuture<NetChannel> filled = new CompletableFuture<>();
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        AtomicReference<ProtoRcvQueue<QuicMessage>> pending = new AtomicReference<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(3);
        ProtoInitializer pipeline = ProtoHelper.typed(QuicMessage.class, QuicMessage.class, limits).nextDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
            while (source.hasMore() && destination.hasSlot()) {
                destination.offerMessage(source.takeMessage());
            }
            return ProtoStatus.Next;
        }).nextDecoder("hold", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
            pending.set(source);
            if (source.queueSize() == limits.getRcvSlotSize()) {
                filled.complete((NetChannel) context.getChannel());
            }
            return ProtoStatus.Next;
        }).nextDecoder(new ProtoHandler<QuicMessage, QuicMessage>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable cause, ProtoExceptionHolder holder) {
                error.complete(cause);
                return ProtoStatus.Next;
            }
        }).build();
        var settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
        var manager = new NetManager();
        var sender = Executors.newSingleThreadExecutor();
        QuicClientConnection peer = null;
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), context -> {
                if (context.getChannel() instanceof QuicStreamChannel) {
                    pipeline.config(context);
                }
            }, settings);
            peer = KwikEndpoints.client(listener.getListenPort(), version).build();
            peer.connect();
            var remote = peer.createStream(true);
            var sent = sender.submit(() -> {
                sendThirty(remote);
                return null;
            });
            NetChannel stream = filled.get(5, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!stream.isReadBackpressured() && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(stream.isReadBackpressured());
            Thread.sleep(300);
            assertFalse(stream.isClose(), "Backpressure closed the stream after accepting UDP input");
            assertFalse(error.isDone(), "Pipeline rejected a STREAM frame");
            int bytes = 0;
            long receiveDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (bytes < 30 && System.nanoTime() < receiveDeadline) {
                QuicMessage buffer = pending.get().takeMessage();
                if (buffer == null) {
                    Thread.sleep(5);
                } else {
                    bytes += buffer.content().readableBytes();
                    buffer.release();
                }
            }
            sent.get(3, TimeUnit.SECONDS);
            assertEquals(30, bytes, "In-flight STREAM data must survive a full pipeline");
            assertFalse(error.isDone(), "Pipeline failed while resuming");
        } finally {
            if (peer != null) {
                peer.close();
            }
            sender.shutdownNow();
            manager.shutdown();
        }
    }

    private static void sendThirty(QuicStream stream) throws IOException, InterruptedException {
        try (var output = stream.getOutputStream()) {
            for (int i = 0; i < 30; i++) {
                sendByte(output, 25);
            }
        }
    }

    private static void sendByte(OutputStream output, int pauseMillis) throws IOException, InterruptedException {
        output.write('x');
        output.flush();
        Thread.sleep(pauseMillis);
    }
}
