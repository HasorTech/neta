/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicReceiveCreditTestSupport;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.send.Sender;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikReceiveStopInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1,false,false", "true,V2,false,false", "false,V1,false,false", "false,V2,false,false", "true,V1,true,false", "true,V2,true,false", "false,V1,true,false", "false,V2,true,false", "true,V1,true,true", "true,V2,true,true", "false,V1,true,true", "false,V2,true,true" })
    void stopDiscardsLateBytesAndKeepsReverseDirection(boolean server, QuicVersion version, boolean loss, boolean shutdown) throws Exception {
        var late = new CompletableFuture<String>();
        var sibling = new CompletableFuture<Void>();
        var inbound = new CompletableFuture<QuicStreamChannel>();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if ("incoming".equals(event.getData()))
                        inbound.complete(stream);
                    else if ("credit-other-stream".equals(event.getData()))
                        sibling.complete(null);
                    else if (event.getData() instanceof String line)
                        late.complete(line);
                });
            }
        };
        var gate = new KwikApplicationReceiveGate(version, server ? Role.Server : Role.Client);
        try (var socket = new KwikDeferredDatagramSocket(false)) {
            socket.configureReceiveGate(gate);
            var trace = new Trace(socket, server, version, gate);
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
            }, settings -> settings.setTpInitialFrameMaxData(32).setTpInitialMaxStreamDataBidiRemote(32), init, socket, trace, (connection, peer, log) -> {
                var initial = trace.parameters.awaitParameters();
                assertEquals(32, initial.getInitialMaxData());
                assertEquals(32, initial.getInitialMaxStreamDataBidiRemote());
                var wire = peer.createStream(true);
                int id = wire.getStreamId();
                assertEquals(trace.id, id);
                var stopPackets = new AtomicInteger();
                int expectedCode = shutdown ? 0 : 123;
                gate.arm(peer, (packet, size) -> {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof StopSendingFrame stop && stop.getStreamId() == id) {
                            if (stop.getErrorCode() != expectedCode)
                                trace.wrongStop.complete(stop.getErrorCode());
                            return stopPackets.incrementAndGet() == 1 && loss;
                        }
                    }
                    return false;
                });
                wire.getOutputStream().write("incoming\n".getBytes(US_ASCII));
                wire.getOutputStream().flush();
                var stream = inbound.get(3, TimeUnit.SECONDS);
                trace.beginDeferring(peer);
                wire.getOutputStream().write("ignored\n".getBytes(US_ASCII));
                wire.getOutputStream().flush();
                var lateFrame = trace.late.get(3, TimeUnit.SECONDS);
                if (shutdown) {
                    stream.shutdownInput().get(3, TimeUnit.SECONDS);
                    assertTrue(stream.isInputClosed());
                    assertFalse(stream.isOutputClosed());
                } else {
                    stream.sendStop(123).get(3, TimeUnit.SECONDS);
                }
                if (loss) {
                    for (int i = 0; i < 3; i++)
                        connection.ping(2000).get(3, TimeUnit.SECONDS);
                }
                var reset = trace.reset.get(3, TimeUnit.SECONDS);
                assertTrue(stopPackets.get() >= (loss ? 2 : 1));
                assertEquals(17, reset.getFinalSize());
                assertEquals(expectedCode, reset.getErrorCode());
                trace.releaseData = true;
                trace.sendAndAwaitAck(peer, lateFrame);
                trace.awaitReceived(f -> f instanceof MaxDataFrame credit && credit.getMaxData() == 49);
                assertEquals(49, trace.maxData);
                assertEquals(32, trace.maxStreamData);
                var other = peer.createStream(true);
                other.getOutputStream().write("credit-other-stream\n".getBytes(US_ASCII));
                other.getOutputStream().close();
                sibling.get(3, TimeUnit.SECONDS);
                assertEquals(37, QuicReceiveCreditTestSupport.received(connection));
                trace.releaseReset = true;
                trace.sendAndAwaitAck(peer, reset);
                assertEquals(37, QuicReceiveCreditTestSupport.received(connection));
                assertFalse(late.isDone());
                if (shutdown)
                    stream.shutdownInput().get(3, TimeUnit.SECONDS);
                else
                    stream.sendStop(124).get(3, TimeUnit.SECONDS);
                stream.sendRawData("reverse".getBytes(US_ASCII)).get(3, TimeUnit.SECONDS);
                assertArrayEquals("reverse".getBytes(US_ASCII), wire.getInputStream().readNBytes(7));
                connection.ping(2000).get(3, TimeUnit.SECONDS);
                trace.awaitReceived(f -> f instanceof MaxDataFrame credit && credit.getMaxData() == 69);
                assertEquals(69, trace.maxData);
                assertFalse(trace.wrongStop.isDone());
            });
        }
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        final    KwikDeferredDatagramSocket          socket;
        final    int                                 id;
        final    TransportParameterTrace             parameters;
        final    CompletableFuture<StreamFrame>      late          = new CompletableFuture<>();
        final    CompletableFuture<ResetStreamFrame> reset         = new CompletableFuture<>();
        final    CompletableFuture<Long>             wrongStop     = new CompletableFuture<>();
        private  Sender                              sender;
        volatile boolean                             releaseData;
        volatile boolean                             releaseReset;
        volatile long                                maxData       = 32;
        volatile long                                maxStreamData = 32;

        Trace(KwikDeferredDatagramSocket socket, boolean server, QuicVersion version, KwikApplicationReceiveGate gate) {
            super(gate);
            this.socket = socket;
            this.id = server ? 0 : 1;
            this.parameters = new TransportParameterTrace(version, server ? Role.Server : Role.Client);
        }

        void beginDeferring(QuicConnectionImpl peer) {
            this.sender = KwikConnectionTestAccess.sender(peer);
            socket.setDeferred(true);
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            var datagram = socket.take();
            if (datagram == null) {
                super.sent(time, packets);
                return;
            }
            int offset = datagram.getOffset();
            try {
                for (var packet : packets) {
                    var remaining = new ArrayList<QuicFrame>();
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof StreamFrame data && data.getStreamId() == id && data.getOffset() == 9 && !releaseData) {
                            late.complete(data);
                        } else if (frame instanceof ResetStreamFrame rst && rst.getStreamId() == id && !releaseReset) {
                            reset.complete(rst);
                        } else {
                            remaining.add(frame);
                        }
                    }
                    if (remaining.size() == packet.getFrames().size()) {
                        socket.forward(new DatagramPacket(datagram.getData(), offset, packet.getSize(), datagram.getSocketAddress()));
                        super.sent(time, List.of(packet));
                    } else if (!remaining.isEmpty()) {
                        // Submit the remaining frames through Kwik so it allocates and tracks the new packet number.
                        for (var frame : remaining) {
                            this.sender.send(frame, EncryptionLevel.App);
                        }
                        this.sender.flush();
                    }
                    offset += packet.getSize();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            parameters.received(time, datagram, packet);
            for (var frame : packet.getFrames()) {
                if (frame instanceof MaxDataFrame credit)
                    maxData = Math.max(credit.getMaxData(), maxData);
                if (frame instanceof MaxStreamDataFrame credit && credit.getStreamId() == id)
                    maxStreamData = Math.max(credit.getMaxData(), maxStreamData);
            }
            super.received(time, datagram, packet);
        }
    }
}
