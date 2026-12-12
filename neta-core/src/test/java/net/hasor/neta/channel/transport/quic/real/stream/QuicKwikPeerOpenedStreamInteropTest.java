/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import net.hasor.neta.channel.transport.quic.real.KwikFeedbackSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportParameters;
import tech.kwik.core.impl.Version;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikPeerOpenedStreamInteropTest {
    private static final byte[] REVERSE = "reverse".getBytes(US_ASCII);

    @ParameterizedTest
    @CsvSource({ "true,V1,true", "true,V2,true", "false,V1,true", "false,V2,true", "true,V1,false", "true,V2,false", "false,V1,false", "false,V2,false" })
    void resetOpensStream(boolean server, QuicVersion version, boolean resetReply) throws Exception {
        CompletableFuture<QuicStreamResetException> bidi = new CompletableFuture<>();
        CompletableFuture<QuicStreamResetException> uni = new CompletableFuture<>();
        AtomicInteger eofEvents = new AtomicInteger();
        AtomicBoolean closedAtReset = new AtomicBoolean();
        CompletableFuture<Future<QuicChannel>> reverseWrite = new CompletableFuture<>();
        AtomicInteger bidiResets = new AtomicInteger();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder("count-eof", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> dest) {
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent) {
                            eofEvents.incrementAndGet();
                        }
                        return true;
                    }
                });
                stream.subscribe(event -> {
                    if (event.getError() instanceof QuicStreamResetException reset) {
                        if (stream.isBidi()) {
                            closedAtReset.set(stream.isInputClosed());
                            if (bidiResets.incrementAndGet() == 1) {
                                reverseWrite.complete(stream.sendRawData(REVERSE));
                            }
                        }
                        (stream.isUni() ? uni : bidi).complete(reset);
                    }
                });
            }
        };
        exchange(server, version, QuicChannelMode.STREAM, tp -> {
        }, setup, (channel, peer, trace) -> {
            var peerBidi = peer.createStream(true);
            peerBidi.resetStream(123);
            peer.createStream(false).resetStream(124);
            for (boolean unidirectional : new boolean[] { false, true }) {
                QuicStreamResetException reset = (unidirectional ? uni : bidi).get(3, TimeUnit.SECONDS);
                assertEquals((server ? 0 : 1) + (unidirectional ? 2 : 0), reset.getStreamId());
                assertEquals(unidirectional ? 124 : 123, reset.getErrorCode());
                assertEquals(0, reset.getFinalSize());
            }
            long bidiId = bidi.get().getStreamId();
            long uniId = uni.get().getStreamId();
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertNull(channel.findStream(uniId));
            assertFalse(channel.getOpenStreams().contains(uniId));
            assertTrue(channel.getOpenStreams().contains(bidiId));
            QuicStreamChannel child = channel.findStream(bidiId);
            reverseWrite.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
            assertArrayEquals(REVERSE, peerBidi.getInputStream().readNBytes(REVERSE.length));
            trace.sendAndAwaitAck(peer, new ResetStreamFrame((int) bidiId, 123, 0));
            trace.sendAndAwaitAck(peer, new StreamFrame((int) bidiId, new byte[0], true));
            assertTrue(closedAtReset.get());
            assertTrue(child.isInputClosed());
            assertFalse(child.isOutputClosed());
            assertEquals(1, bidiResets.get());
            assertEquals(0, eofEvents.get());
            if (resetReply) {
                child.sendReset(125, 7).get(3, TimeUnit.SECONDS);
                assertTrue(child.isOutputClosed());
            } else {
                child.closeNow();
            }
            if (resetReply) {
                trace.awaitReceived(frame -> frame instanceof ResetStreamFrame reset && reset.getStreamId() == bidiId && reset.getErrorCode() == 125 && reset.getFinalSize() == REVERSE.length);
            } else {
                assertEquals(-1, peerBidi.getInputStream().read());
            }
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertFalse(channel.getOpenStreams().contains(bidiId));
            assertNull(channel.findStream(bidiId));
        });
    }

    private enum Stop {
        READY,
        PEER,
        PEER_LOSS,
        LOCAL,
        LOCAL_LOSS
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,READY", "true,V2,READY", "false,V1,READY", "false,V2,READY", "true,V1,PEER", "true,V2,PEER", "false,V1,PEER", "false,V2,PEER", "true,V1,PEER_LOSS", "true,V2,PEER_LOSS", "false,V1,PEER_LOSS", "false,V2,PEER_LOSS", "true,V1,LOCAL", "true,V2,LOCAL", "false,V1,LOCAL", "false,V2,LOCAL", "true,V1,LOCAL_LOSS", "true,V2,LOCAL_LOSS", "false,V1,LOCAL_LOSS", "false,V2,LOCAL_LOSS" })
    void resetAfterStop(boolean server, QuicVersion version, Stop scenario) throws Exception {
        CompletableFuture<QuicStopSendingException> stopped = new CompletableFuture<>();
        AtomicInteger stopNotifications = new AtomicInteger();
        AtomicBoolean outputClosedAtStop = new AtomicBoolean();
        CompletableFuture<String> reverse = new CompletableFuture<>();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getError() instanceof QuicStopSendingException stop && stop.getStreamId() == stream.getStreamId()) {
                        stopNotifications.incrementAndGet();
                        outputClosedAtStop.set(stream.isOutputClosed());
                        stopped.complete(stop);
                    }
                    if (event.getData() instanceof String data) {
                        reverse.complete(data);
                    }
                });
            }
        };
        exchange(server, version, QuicChannelMode.STREAM, tp -> {
            tp.setInitialMaxData(25);
            tp.setInitialMaxStreamDataBidiRemote(17);
        }, setup, (channel, peer, trace) -> {
            boolean ready = scenario == Stop.READY;
            boolean loss = scenario == Stop.PEER_LOSS || scenario == Stop.LOCAL_LOSS;
            boolean localReset = scenario == Stop.LOCAL || scenario == Stop.LOCAL_LOSS;
            int id = ready ? (server ? 0 : 1) : (server ? 1 : 0);
            int size = ready ? 0 : 17;
            var dropped = new CompletableFuture<Long>();
            var accepted = new CompletableFuture<Long>();
            trace.gate.arm(peer, (packet, datagramSize) -> {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof ResetStreamFrame reset && reset.getStreamId() == id && reset.getFinalSize() == size && reset.getErrorCode() == 123) {
                        if (loss && dropped.complete(packet.getPacketNumber()))
                            return true;
                        accepted.complete(packet.getPacketNumber());
                    }
                }
                return false;
            });
            var stop = new StopSendingFrame(Version.of(version), id, 123L);
            QuicStream peerStream;
            if (ready) {
                peerStream = peer.createStream(true);
                assertEquals(id, peerStream.getStreamId());
                trace.sendAndAwaitAck(peer, stop);
            } else {
                var incoming = new CompletableFuture<QuicStream>();
                peer.setPeerInitiatedStreamCallback(incoming::complete);
                var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                var pending = stream.sendRawData("x".repeat(64).getBytes(US_ASCII));
                peerStream = incoming.get(3, TimeUnit.SECONDS);
                assertEquals(id, peerStream.getStreamId());
                assertArrayEquals("x".repeat(17).getBytes(US_ASCII), peerStream.getInputStream().readNBytes(17));
                QuicWriteCreditTestSupport.awaitWriters(channel, 1);
                var rejected = assertThrows(ExecutionException.class, () -> stream.sendReset(123, 16).get(3, TimeUnit.SECONDS));
                assertInstanceOf(IllegalArgumentException.class, rejected.getCause());
                assertFalse(stream.isOutputClosed());
                if (localReset) {
                    stream.sendReset(123, 17).get(3, TimeUnit.SECONDS);
                    assertTrue(stream.isOutputClosed());
                    assertFalse(stream.isInputClosed());
                } else {
                    trace.sendAndAwaitAck(peer, stop);
                }
                assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
                QuicWriteCreditTestSupport.awaitWriters(channel, 0);
                var wrongSize = assertThrows(ExecutionException.class, () -> stream.sendReset(123, 16).get(3, TimeUnit.SECONDS));
                assertInstanceOf(IllegalArgumentException.class, wrongSize.getCause());
                assertThrows(ExecutionException.class, () -> stream.sendRawData(new byte[] { 1 }).get(3, TimeUnit.SECONDS));
            }
            long resetNumber = accepted.get(4, TimeUnit.SECONDS);
            if (loss)
                assertTrue(resetNumber > dropped.get(2, TimeUnit.SECONDS));
            peerStream.getOutputStream().write("reverse\n".getBytes(US_ASCII));
            peerStream.getOutputStream().close();
            assertEquals("reverse", reverse.get(3, TimeUnit.SECONDS));
            trace.sendAndAwaitAck(peer, new StopSendingFrame(Version.of(version), id, 123L));
            if (localReset) {
                assertFalse(stopped.isDone());
                assertEquals(0, stopNotifications.get());
            } else {
                assertEquals(123, stopped.get(3, TimeUnit.SECONDS).getErrorCode());
                assertTrue(outputClosedAtStop.get());
                assertEquals(1, stopNotifications.get());
            }
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        });
    }

    private enum Credit {
        DIRECT,
        IMPLICIT,
        CONTROLS
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,DIRECT", "true,V2,DIRECT", "false,V1,DIRECT", "false,V2,DIRECT", "true,V1,IMPLICIT", "true,V2,IMPLICIT", "false,V1,IMPLICIT", "false,V2,IMPLICIT", "true,V1,CONTROLS", "true,V2,CONTROLS", "false,V1,CONTROLS", "false,V2,CONTROLS" })
    void creditOpensStream(boolean server, QuicVersion version, Credit scenario) throws Exception {
        exchange(server, version, QuicChannelMode.CHANNEL, this::oneByteLimit, ctx -> {
        }, (channel, peer, trace) -> {
            var first = peer.createStream(true);
            int id = first.getStreamId();
            assertEquals(server ? 0 : 1, id);
            var grant = first;
            if (scenario != Credit.DIRECT)
                grant = peer.createStream(true);
            if (scenario == Credit.CONTROLS) {
                peer.createStream(false);
                var highUni = peer.createStream(false);
                highUni.getOutputStream().write('x');
                highUni.getOutputStream().close();
                trace.awaitSent(frame -> frame instanceof StreamFrame data && data.getStreamId() == id + 6 && data.isFinal());
                grant = peer.createStream(true);
            }
            trace.sendAndAwaitAck(peer, new MaxStreamDataFrame(grant.getStreamId(), 128));
            trace.checkOpeningFrames(id, grant.getStreamId(), scenario);
            if (scenario == Credit.CONTROLS) {
                assertThrows(ExecutionException.class, () -> channel.sendReset(id + 2, 42, 0).get(3, TimeUnit.SECONDS));
                assertThrows(ExecutionException.class, () -> channel.sendStop(id + 12, 41).get(3, TimeUnit.SECONDS));
                channel.sendReset(id, 42, 0).get(3, TimeUnit.SECONDS);
                channel.sendStop(id + 4, 41).get(3, TimeUnit.SECONDS);
                channel.sendStop(id + 2, 43).get(3, TimeUnit.SECONDS);
                trace.awaitReceived(frame -> frame instanceof ResetStreamFrame reset && reset.getStreamId() == id && reset.getErrorCode() == 42 && reset.getFinalSize() == 0);
                trace.awaitReceived(frame -> frame instanceof StopSendingFrame stop && stop.getStreamId() == id + 4 && stop.getErrorCode() == 41);
                trace.awaitReceived(frame -> frame instanceof StopSendingFrame stop && stop.getStreamId() == id + 2 && stop.getErrorCode() == 43);
            } else {
                if (scenario == Credit.IMPLICIT) {
                    assertFalse(channel.getOpenStreams().contains((long) id));
                    assertThrows(ExecutionException.class, () -> channel.sendData(QuicMessage.of(id + 8, ByteBuf.wrap(new byte[1]), true)).get(3, TimeUnit.SECONDS));
                }
                byte[] reply = new byte[scenario == Credit.DIRECT ? 64 : 1];
                channel.sendData(QuicMessage.of(id, ByteBuf.wrap(reply), true)).get(3, TimeUnit.SECONDS);
                assertArrayEquals(reply, first.getInputStream().readAllBytes());
            }
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        });
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void highPeerStreamIdDoesNotAllocateInterveningStreamStates(boolean server, QuicVersion version) throws Exception {
        int highId = 4_000_000 + (server ? 0 : 1);
        var received = new CompletableFuture<String>();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicChannel channel) {
                channel.subscribe(event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            if (message.streamId() == highId)
                                received.complete(new String(message.content().asByteArray(), US_ASCII));
                        } finally {
                            message.release();
                        }
                    }
                });
            }
        };
        exchange(server, version, QuicChannelMode.CHANNEL, tp -> {
        }, settings -> settings.setTpInitialMaxStreamsBidi(1_000_001), setup, (channel, peer, trace) -> {
            trace.sendAndAwaitAck(peer, new StreamFrame(highId, "hi".getBytes(US_ASCII), false));
            assertEquals("hi", received.get(3, TimeUnit.SECONDS));
            assertEquals(java.util.Set.of((long) highId), channel.getOpenStreams());
            assertEquals(1, QuicReceiveCreditTestSupport.retainedStreamStates(channel));
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        });
    }

    private enum Retirement {
        NORMAL,
        STREAM,
        RESET
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,NORMAL", "false,V1,NORMAL", "true,V2,NORMAL", "false,V2,NORMAL", "true,V1,STREAM", "false,V1,STREAM", "true,V2,STREAM", "false,V2,STREAM", "true,V1,RESET", "false,V1,RESET", "true,V2,RESET", "false,V2,RESET" })
    void compactsRetiredStreamsAndRemembersTheirFinalSize(boolean server, QuicVersion version, Retirement mode) throws Exception {
        var fins = new AtomicInteger();
        var laterFinished = new CompletableFuture<Void>();
        var allFinished = new CompletableFuture<Void>();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicChannel channel) {
                channel.subscribe(SubscribeMode.SYNC, event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            if (message.isFin()) {
                                int count = fins.incrementAndGet();
                                if (count == 511)
                                    laterFinished.complete(null);
                                if (count == 512)
                                    allFinished.complete(null);
                            }
                        } finally {
                            message.release();
                        }
                    }
                });
            }
        };
        exchange(server, version, QuicChannelMode.CHANNEL, tp -> {
        }, settings -> settings.setTpInitialMaxStreamsUni(512), setup, (channel, peer, trace) -> {
            var first = peer.createStream(false);
            int id = first.getStreamId();
            assertEquals(server ? 2 : 3, id);
            first.getOutputStream().write('x');
            first.getOutputStream().flush();
            for (int i = 1; i < 512; i++) {
                var stream = peer.createStream(false);
                try (var data = stream.getOutputStream()) {
                    data.write('x');
                }
            }
            laterFinished.get(8, TimeUnit.SECONDS);
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(java.util.Set.of((long) id), channel.getOpenStreams());
            assertEquals(1, QuicReceiveCreditTestSupport.retainedStreamStates(channel));
            first.getOutputStream().close();
            allFinished.get(3, TimeUnit.SECONDS);
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(0, QuicReceiveCreditTestSupport.retainedStreamStates(channel));
            assertEquals(512, QuicReceiveCreditTestSupport.received(channel));
            QuicReceiveCreditTestSupport.assertRetirementHistory(channel, id, true);
            var closed = new CompletableFuture<Void>();
            channel.onClose(ignored -> closed.complete(null));
            if (mode == Retirement.NORMAL) {
                channel.closeWithError(0, "complete").get(3, TimeUnit.SECONDS);
            } else {
                peer.send(mode == Retirement.RESET ? new ResetStreamFrame(id, 0, 2) : new StreamFrame(id, 1, new byte[] { 'x' }, false), lost -> {
                }, true);
                trace.assertTransportClose(6, mode == Retirement.RESET ? 4 : 14);
            }
            closed.get(3, TimeUnit.SECONDS);
            QuicReceiveCreditTestSupport.assertRetirementHistory(channel, id, false);
        });
    }

    private void exchange(boolean netaServer, QuicVersion version, QuicChannelMode mode, Consumer<TransportParameters> configure, ProtoInitializer initializer, KwikStreamExchange.Check<Trace> check) throws Exception {
        exchange(netaServer, version, mode, configure, settings -> {
        }, initializer, check);
    }

    private void exchange(boolean netaServer, QuicVersion version, QuicChannelMode mode, Consumer<TransportParameters> configure, Consumer<QuicSoConfig> configureNeta, ProtoInitializer initializer, KwikStreamExchange.Check<Trace> check) throws Exception {
        var gate = new KwikApplicationReceiveGate(version, netaServer ? Role.Server : Role.Client);
        try (var socket = new KwikFeedbackSocket(gate)) {
            KwikStreamExchange.run(netaServer, version, mode, configure, configureNeta, initializer, socket, new Trace(gate), check);
        }
    }

    private void oneByteLimit(TransportParameters parameters) {
        parameters.setInitialMaxStreamDataBidiLocal(1);
        parameters.setInitialMaxStreamDataBidiRemote(1);
        parameters.setInitialMaxStreamDataUni(1);
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        private final KwikApplicationReceiveGate gate;

        Trace(KwikApplicationReceiveGate gate) {
            super(gate);
            this.gate = gate;
        }

        synchronized void checkOpeningFrames(int first, int granted, Credit scenario) {
            for (var packet : sentPackets()) {
                for (var frame : packet.getFrames()) {
                    int id;
                    if (frame instanceof StreamFrame data) {
                        id = data.getStreamId();
                        assertNotEquals(granted, id);
                    } else if (frame instanceof MaxStreamDataFrame max)
                        id = max.getStreamId();
                    else if (frame instanceof ResetStreamFrame reset)
                        id = reset.getStreamId();
                    else if (frame instanceof StopSendingFrame stop)
                        id = stop.getStreamId();
                    else if (frame instanceof StreamDataBlockedFrame blocked)
                        id = blocked.getStreamId();
                    else
                        continue;
                    if (scenario != Credit.DIRECT)
                        assertNotEquals(first, id);
                    if (scenario == Credit.CONTROLS) {
                        assertNotEquals(first + 2, id);
                        assertNotEquals(first + 4, id);
                    }
                }
            }
        }
    }
}
