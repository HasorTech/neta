/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.Role;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import tech.kwik.core.server.ServerConnector;
import static org.junit.jupiter.api.Assertions.*;

class QuicCreditBackpressureInteropTest {

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void windowUpdatesFollowResumedPipeline(boolean netaServer, QuicVersion version) throws Exception {
        CompletableFuture<NetChannel> filled = new CompletableFuture<>();
        AtomicReference<ProtoRcvQueue<QuicMessage>> pending = new AtomicReference<>();
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        CompletableFuture<Void> drained = new CompletableFuture<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        ProtoInitializer pipeline = ProtoHelper.typed(QuicMessage.class, QuicMessage.class, limits).nextDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, destination) -> {
            while (source.hasMore() && destination.hasSlot()) {
                destination.offerMessage(source.takeMessage());
            }
            return ProtoStatus.Next;
        }).nextDecoder("hold", limits, new ProtoHandler<QuicMessage, QuicMessage>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                pending.set(source);
                if (source.queueSize() == limits.getRcvSlotSize()) {
                    filled.complete((NetChannel) context.getChannel());
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent close) {
                    CompletableFuture<Void> completion = close.defer();
                    drained.thenRun(() -> completion.complete(null));
                }
                return true;
            }
        }).nextDecoder(new ProtoHandler<QuicMessage, QuicMessage>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<QuicMessage> source, ProtoSndQueue<QuicMessage> destination) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable failure, ProtoExceptionHolder holder) {
                error.complete(failure);
                return ProtoStatus.Next;
            }
        }).build();

        var config = KwikEndpoints.config(version, netaServer).setStreamMode(QuicChannelMode.STREAM);
        config.setTpInitialFrameMaxData(64);
        config.setTpInitialMaxStreamDataBidiLocal(64);
        config.setTpInitialMaxStreamDataBidiRemote(64);
        var manager = new NetManager();
        var sender = Executors.newSingleThreadExecutor();
        var peerStream = new CompletableFuture<QuicStream>();
        var sendRest = new CompletableFuture<Void>();
        var trace = new CreditTrace(version, netaServer ? Role.Server : Role.Client);
        QuicClientConnection client = null;
        ServerConnector server = null;
        try (var socket = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            ProtoInitializer init = context -> {
                if (context.getChannel() instanceof QuicStreamChannel) {
                    pipeline.config(context);
                }
            };
            if (netaServer) {
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), init, config);
                client = KwikEndpoints.client(listener.getListenPort(), version).logger(trace).build();
                client.connect();
                peerStream.complete(client.createStream(true));
            } else {
                server = KwikEndpoints.server(socket, version, trace);
                server.registerApplicationProtocol(KwikEndpoints.ALPN, (alpn, peer) -> new ApplicationProtocolConnection() {
                    @Override
                    public void acceptPeerInitiatedStream(QuicStream stream) {
                        peerStream.complete(stream);
                    }
                });
                server.start();
                var channel = (QuicChannel) manager.connectAsync(socket.getLocalSocketAddress(), init, config).get(8, TimeUnit.SECONDS);
                channel.newBidiStreamAsync().get(5, TimeUnit.SECONDS).sendRawData(new byte[] { 1 }).get(5, TimeUnit.SECONDS);
            }
            QuicStream remote = peerStream.get(5, TimeUnit.SECONDS);
            var output = remote.getOutputStream();
            var sent = sender.submit(() -> {
                for (int i = 0; i < 5; i++) {
                    output.write('x');
                    output.flush();
                    Thread.sleep(60);
                }
                sendRest.get(5, TimeUnit.SECONDS);
                byte[] rest = new byte[95];
                Arrays.fill(rest, (byte) 'x');
                output.write(rest);
                output.close();
                return null;
            });
            NetChannel stream = filled.get(8, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!stream.isReadBackpressured() && System.nanoTime() < deadline && !stream.isClose()) {
                Thread.sleep(5);
            }
            assertTrue(stream.isReadBackpressured(), "Receive pipeline never reached its entrance limit");
            assertFalse(stream.isClose(), "The full pipeline closed the stream");
            sendRest.complete(null);
            sent.get(5, TimeUnit.SECONDS);
            trace.atLimit.get(5, TimeUnit.SECONDS);
            Thread.sleep(200);
            assertEquals(64, trace.highestOffset);
            var parameters = trace.parameters.awaitParameters();
            assertEquals(64, parameters.getInitialMaxData());
            long streamLimit = netaServer ? parameters.getInitialMaxStreamDataBidiRemote() : parameters.getInitialMaxStreamDataBidiLocal();
            assertEquals(64, streamLimit);
            assertEquals(0, trace.connectionLimit, "connection credit must not increase while reads are held");
            assertEquals(0, trace.streamLimit, "stream credit must not increase while reads are held");
            var blocked = trace.blocked.get(3, TimeUnit.SECONDS);
            assertEquals(remote.getStreamId(), blocked.getStreamId());
            assertEquals(64, blocked.getStreamDataLimit());
            assertFalse(stream.isClose(), "Admitted bytes caused the full pipeline to close");
            assertFalse(error.isDone(), "Pipeline rejected in-flight data");

            int received = 0;
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (received < 100 && System.nanoTime() < deadline) {
                QuicMessage buffer = pending.get().takeMessage();
                if (buffer == null) {
                    Thread.sleep(5);
                } else {
                    received += buffer.content().readableBytes();
                    buffer.release();
                }
            }
            drained.complete(null);
            assertEquals(100, received, "Flow-controlled bytes must survive pipeline backpressure");
            trace.finAcknowledged.get(5, TimeUnit.SECONDS);
            assertEquals(100, trace.highestOffset);
            assertTrue(trace.connectionLimit > 64);
            assertTrue(trace.streamLimit > 64);
            if (error.isDone()) {
                throw new AssertionError("Pipeline failed while resuming", error.join());
            }
        } finally {
            drained.complete(null);
            sender.shutdownNow();
            if (client != null) {
                client.close();
            }
            if (server != null) {
                server.close();
            }
            manager.shutdown();
        }
    }

    private static class CreditTrace extends NullLogger {
        final    CompletableFuture<Void> atLimit             = new CompletableFuture<>();
        final    CompletableFuture<Void> finAcknowledged     = new CompletableFuture<>();
        final    Set<Long>               finPackets          = new HashSet<>();
        final    Set<Long>               acknowledgedPackets = new HashSet<>();
        volatile long                    highestOffset;
        volatile long                    connectionLimit;
        volatile long                    streamLimit;

        final TransportParameterTrace                   parameters;
        final CompletableFuture<StreamDataBlockedFrame> blocked = new CompletableFuture<>();

        CreditTrace(QuicVersion version, Role sender) {
            this.parameters = new TransportParameterTrace(version, sender);
        }

        @Override
        public synchronized void sent(Instant instant, List<QuicPacket> packets) {
            for (var packet : packets) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof StreamDataBlockedFrame blockedFrame) {
                        blocked.complete(blockedFrame);
                    } else if (frame instanceof StreamFrame stream) {
                        highestOffset = Math.max(highestOffset, stream.getUpToOffset());
                        if (highestOffset >= 64) {
                            atLimit.complete(null);
                        }
                        if (stream.isFinal()) {
                            finPackets.add(packet.getPacketNumber());
                            if (acknowledgedPackets.contains(packet.getPacketNumber())) {
                                finAcknowledged.complete(null);
                            }
                        }
                    }
                }
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            parameters.received(time, datagram, packet);
            if (packet instanceof ShortHeaderPacket) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof MaxDataFrame credit) {
                        connectionLimit = Math.max(connectionLimit, credit.getMaxData());
                    } else if (frame instanceof MaxStreamDataFrame credit) {
                        streamLimit = Math.max(streamLimit, credit.getMaxData());
                    } else if (frame instanceof AckFrame ack) {
                        ack.getAckedPacketNumbers().forEach(acknowledgedPackets::add);
                        if (finPackets.stream().anyMatch(acknowledgedPackets::contains)) {
                            finAcknowledged.complete(null);
                        }
                    }
                }
            }
        }
    }
}
