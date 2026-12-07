/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.*;
import net.hasor.neta.channel.transport.quic.real.handshake.TransportParameterTrace;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.*;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.packet.QuicPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikGappedFinInteropTest {
    private static final long COUNT_LIMIT = 1L << 60;

    private enum Case {
        FIN(0, 0),
        LATE_STREAM(6, 14),
        LATE_RESET(6, 4),
        UNI_STREAM(5, 14),
        UNI_RESET(5, 4),
        UNI_STOP(5, 5),
        UNI_CREDIT(5, 17),
        UNI_BLOCKED(5, 21),
        UNOPENED_STREAM(5, 14),
        UNOPENED_STOP(5, 5),
        LIMIT_STREAM(4, 14),
        LIMIT_RESET(4, 4),
        LIMIT_STOP(4, 5),
        LIMIT_CREDIT(4, 17),
        LIMIT_BLOCKED(4, 21),
        UNKNOWN(7, 63),
        SHORT_CID(7, 24),
        SHORT_CHALLENGE(7, 26),
        SHORT_RESPONSE(7, 27),
        SHORT_CLOSE(7, 28),
        SHORT_CREDIT(7, 17),
        MAX_BIDI(7, 18),
        MAX_UNI(7, 19),
        BLOCKED_BIDI(7, 22),
        BLOCKED_UNI(7, 23),
        DG_LIMIT(10, 48),
        DG_LIMIT_LEN(10, 49),
        DG_DISABLED(10, 48),
        DG_DISABLED_LEN(10, 49),
        DG_SHORT_LEN(7, 49),
        DG_SHORT_PAYLOAD(7, 49);

        final int error;
        final int type;

        Case(int error, int type) {
            this.error = error;
            this.type = type;
        }

        boolean checksCount() {
            return this == MAX_BIDI || this == MAX_UNI || this == BLOCKED_BIDI || this == BLOCKED_UNI;
        }

        boolean checksDatagram() {
            return type == 48 || type == 49;
        }
    }

    static Stream<Arguments> cases() {
        return Stream.of(Case.values()).flatMap(scenario -> Stream.of(QuicVersion.V1, QuicVersion.V2).flatMap(version -> Stream.of(true, false).map(server -> Arguments.of(server, version, scenario))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void reassemblesFinalSizeThenChecksFrame(boolean server, QuicVersion version, Case scenario) throws Exception {
        var finished = new CompletableFuture<String>();
        var closed = new CompletableFuture<Void>();
        var errors = new AtomicInteger();
        List<String> datagrams = new CopyOnWriteArrayList<>();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicChannel connection) {
                var text = new StringBuilder();
                connection.onClose(ignored -> closed.complete(null));
                ctx.addLastDecoder(QuicInteropErrorObserver.observeQuicError(QuicException.class, (context, error) -> {
                    if (scenario.error != 0 && error.getErrorCode() == scenario.error) {
                        errors.incrementAndGet();
                        context.getChannel().closeNow();
                    }
                }));
                connection.subscribe(SubscribeMode.SYNC, event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            text.append(new String(message.content().asByteArray(), US_ASCII));
                            if (message.isFin())
                                finished.complete(text.toString());
                        } finally {
                            message.release();
                        }
                    }
                });
            } else if (scenario.checksDatagram() && ctx.getChannel() instanceof QuicDatagramChannel channel) {
                ctx.addLastDecoder(new net.hasor.neta.channel.transport.quic.QuicTestDatagramDecoder());
                ctx.addLast(new StringDuplex());
                channel.subscribe(event -> event.isInbound() && event.isSuccess(), SubscribeMode.SYNC, event -> datagrams.add((String) event.getData()));
            }
        };
        int datagramLimit = scenario == Case.DG_DISABLED || scenario == Case.DG_DISABLED_LEN ? 0 : 9;
        var trace = new Trace(server, version);
        KwikStreamExchange.run(server, version, QuicChannelMode.CHANNEL, tp -> {
        }, config -> {
            config.setTpInitialMaxStreamDataBidiRemote(64);
            if (scenario.error == 4)
                config.setTpInitialMaxStreamsBidi(1);
            if (scenario.checksCount())
                config.setTpInitialMaxStreamsBidi(COUNT_LIMIT).setTpInitialMaxStreamsUni(COUNT_LIMIT);
            if (scenario.checksDatagram())
                config.setTpInitialDatagramFrameMaxData(datagramLimit);
        }, init, trace, (channel, peer, log) -> {
            var params = trace.parameters.awaitParameters();
            assertEquals(64, params.getInitialMaxStreamDataBidiRemote());
            if (scenario.error == 4)
                assertEquals(1, params.getInitialMaxStreamsBidi());
            if (scenario.checksDatagram())
                assertEquals(datagramLimit, params.getMaxDatagramFrameSize());
            int id = peer.createStream(true).getStreamId();
            sendFinalAndPrefix(trace, peer, id);
            assertFalse(finished.isDone());
            trace.sendAndAwaitAck(peer, gap(id));
            assertEquals("a".repeat(40) + "b".repeat(12) + "c".repeat(12), finished.get(3, TimeUnit.SECONDS));
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(64, QuicReceiveCreditTestSupport.received(channel));
            assertFalse(trace.sawStreamCredit);
            if (scenario == Case.FIN)
                return;
            if (scenario.checksCount()) {
                for (int type : new int[] { 18, 19, 22, 23 })
                    trace.sendAndAwaitAck(peer, countFrame(type, COUNT_LIMIT));
                for (int type : new int[] { 18, 19 })
                    trace.sendAndAwaitAck(peer, countFrame(type, COUNT_LIMIT - 1));
                assertEquals(COUNT_LIMIT, channel.getBidiMaxStreams());
                assertEquals(COUNT_LIMIT, channel.getUniMaxStreams());
            }
            if (scenario == Case.DG_LIMIT || scenario == Case.DG_LIMIT_LEN) {
                trace.sendAndAwaitAck(peer, datagram(scenario.type, scenario.type == 48 ? "atlimit!" : "atlimit"));
            }
            peer.send(followup(scenario, id, Version.of(version)), lost -> {
            }, true);
            trace.assertTransportClose(scenario.error, scenario.type);
            closed.get(3, TimeUnit.SECONDS);
            assertEquals(1, errors.get());
            assertEquals(scenario == Case.DG_LIMIT ? List.of("atlimit!") : scenario == Case.DG_LIMIT_LEN ? List.of("atlimit") : List.of(), datagrams);
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    public void peerFinCompletesChildInputAfterLastByte(boolean server, QuicVersion version) throws Exception {
        CompletableFuture<QuicStreamChannel> child = new CompletableFuture<>();
        CompletableFuture<CompletableFuture<Void>> eof = new CompletableFuture<>();
        AtomicInteger resets = new AtomicInteger();
        AtomicInteger eofEvents = new AtomicInteger();
        StringBuilder bytes = new StringBuilder();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder("observe-fin", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> dest) {
                        while (source.hasMore()) {
                            ByteBuf data = source.takeMessage();
                            assertTrue(data.readableBytes() > 0, "remote FIN must not enqueue a synthetic data buffer");
                            bytes.append(new String(data.asByteArray(), US_ASCII));
                            data.release();
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent end) {
                            eofEvents.incrementAndGet();
                            assertFalse(end.isLocal());
                            assertEquals("a".repeat(40) + "b".repeat(12) + "c".repeat(12), bytes.toString());
                            CompletableFuture<Void> finish = end.defer();
                            stream.sendRawData(new byte[] { 'f' });
                            assertTrue(eof.complete(finish));
                        }
                        return true;
                    }
                });
                stream.subscribe(event -> {
                    if (event.getError() instanceof QuicStreamResetException) {
                        resets.incrementAndGet();
                    }
                });
                child.complete(stream);
            }
        };
        var trace = new Trace(server, version);
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
        }, config -> {
        }, setup, trace, (connection, peer, log) -> {
            var wireStream = peer.createStream(true);
            int id = wireStream.getStreamId();
            sendFinalAndPrefix(trace, peer, id);
            trace.sendAndAwaitAck(peer, gap(id));
            connection.ping(2000).get(3, TimeUnit.SECONDS);
            assertFalse(trace.sawStreamCredit);
            QuicStreamChannel stream = child.get(3, TimeUnit.SECONDS);
            CompletableFuture<Void> finish = eof.get(3, TimeUnit.SECONDS);
            assertFalse(stream.isInputClosed());
            assertEquals('f', wireStream.getInputStream().read());
            trace.sendAndAwaitAck(peer, new ResetStreamFrame(id, 42, 64));
            assertFalse(stream.isInputClosed());
            finish.complete(null);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!stream.isInputClosed() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertTrue(stream.isInputClosed());
            assertFalse(connection.isInputClosed());
            stream.sendRawData(new byte[] { 'r' }).get(3, TimeUnit.SECONDS);
            assertEquals('r', wireStream.getInputStream().read());
            assertEquals(0, resets.get());
            assertEquals(1, eofEvents.get());
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1,64", "true,V1,64", "false,V2,64", "true,V2,64", "false,V1,63", "true,V1,63", "false,V2,63", "true,V2,63" })
    public void resetBeforeFinGapIsFilledChecksFinalSize(boolean server, QuicVersion version, int finalSize) throws Exception {
        CompletableFuture<QuicStreamChannel> child = new CompletableFuture<>();
        CompletableFuture<QuicStreamResetException> reset = new CompletableFuture<>();
        AtomicBoolean closedAtReset = new AtomicBoolean();
        AtomicInteger resets = new AtomicInteger();
        AtomicInteger eofEvents = new AtomicInteger();
        StringBuffer bytes = new StringBuffer();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder("observe-gapped-fin", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> dest) {
                        while (source.hasMore()) {
                            ByteBuf data = source.takeMessage();
                            try {
                                bytes.append(new String(data.asByteArray(), US_ASCII));
                            } finally {
                                data.release();
                            }
                        }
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
                    if (event.getError() instanceof QuicStreamResetException error) {
                        closedAtReset.set(stream.isInputClosed());
                        resets.incrementAndGet();
                        reset.complete(error);
                    }
                });
                child.complete(stream);
            }
        };
        var trace = new Trace(server, version);
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
        }, config -> {
        }, setup, trace, (connection, peer, log) -> {
            var wireStream = peer.createStream(true);
            int id = wireStream.getStreamId();
            sendFinalAndPrefix(trace, peer, id);
            QuicStreamChannel stream = child.get(3, TimeUnit.SECONDS);
            assertFalse(stream.isInputClosed());
            assertEquals("a".repeat(40), bytes.toString());
            assertEquals(0, eofEvents.get());
            var frame = new ResetStreamFrame(id, 42, finalSize);
            if (finalSize != 64) {
                peer.send(frame, lost -> {
                }, true);
                trace.assertTransportClose(6, 4);
                assertEquals(0, resets.get());
                assertEquals(0, eofEvents.get());
                return;
            }
            trace.sendAndAwaitAck(peer, frame);
            QuicStreamResetException error = reset.get(3, TimeUnit.SECONDS);
            assertEquals(42, error.getErrorCode());
            assertEquals(64, error.getFinalSize());
            assertTrue(closedAtReset.get());
            trace.sendAndAwaitAck(peer, gap(id));
            assertEquals("a".repeat(40), bytes.toString());
            assertFalse(stream.isOutputClosed());
            stream.sendRawData(new byte[] { 'r' }).get(3, TimeUnit.SECONDS);
            assertEquals('r', wireStream.getInputStream().read());
            connection.ping(2000).get(3, TimeUnit.SECONDS);
            assertEquals(1, resets.get());
            assertEquals(0, eofEvents.get());
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    public void stoppingBufferedBidirectionalFinIgnoresLateDuplicate(boolean server, QuicVersion version) throws Exception {
        CompletableFuture<QuicStreamChannel> child = new CompletableFuture<>();
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLastDecoder("forward", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        target.offerMessage(source.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("hold", limits, (ProtoHandler<QuicMessage, QuicMessage>) (context, source, target) -> ProtoStatus.Next);
                child.complete(stream);
            }
        };
        var trace = new Trace(server, version);
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
        }, config -> {
        }, setup, trace, (connection, peer, log) -> {
            var wireStream = peer.createStream(true);
            int id = wireStream.getStreamId();
            for (int offset = 0; offset < 3; offset++) {
                trace.sendAndAwaitAck(peer, new StreamFrame(id, offset, new byte[] { (byte) ('a' + offset) }, offset == 2));
            }
            QuicStreamChannel stream = child.get(3, TimeUnit.SECONDS);
            assertTrue(stream.isReadBackpressured());
            stream.sendStop(123).get(3, TimeUnit.SECONDS);
            connection.ping(2000).get(3, TimeUnit.SECONDS);
            trace.sendAndAwaitAck(peer, new StreamFrame(id, 1, new byte[] { 'b' }, false));
            assertFalse(trace.sawStop);
            assertEquals(3, QuicReceiveCreditTestSupport.received(connection));
            stream.sendRawData(new byte[] { 'r' }).get(3, TimeUnit.SECONDS);
            assertEquals('r', wireStream.getInputStream().read());
        });
    }

    @ParameterizedTest
    @CsvSource({ "false,V1", "true,V1", "false,V2", "true,V2" })
    public void stoppedReceiveOnlyStreamRetiresWhenItsFinGapIsFilled(boolean server, QuicVersion version) throws Exception {
        var delivered = new AtomicInteger();
        ProtoInitializer setup = ctx -> {
            if (ctx.getChannel() instanceof QuicChannel connection) {
                connection.subscribe(event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            delivered.addAndGet(message.content().readableBytes());
                        } finally {
                            message.release();
                        }
                    }
                });
            }
        };
        var gate = new KwikApplicationReceiveGate(version, server ? Role.Server : Role.Client);
        var trace = new Trace(server, version, gate);
        try (var socket = new KwikFeedbackSocket(gate)) {
            KwikStreamExchange.run(server, version, QuicChannelMode.CHANNEL, tp -> {
            }, config -> config.setTpInitialMaxStreamDataUni(64), setup, socket, trace, (connection, peer, log) -> {
                int id = peer.createStream(false).getStreamId();
                // The peer fills its FIN gap after STOP instead of resetting the stream.
                gate.arm(peer, (packet, size) -> packet.getFrames().stream().anyMatch(StopSendingFrame.class::isInstance));
                sendFinalAndPrefix(trace, peer, id);
                assertEquals(64, QuicReceiveCreditTestSupport.received(connection));
                assertEquals(40, delivered.get());
                connection.sendStop(id, 123).get(3, TimeUnit.SECONDS);
                assertEquals(1, QuicReceiveCreditTestSupport.retainedStreamStates(connection));
                trace.sendAndAwaitAck(peer, gap(id));
                connection.ping(2000).get(3, TimeUnit.SECONDS);
                assertFalse(trace.sawStreamCredit);
                assertEquals(0, QuicReceiveCreditTestSupport.retainedStreamStates(connection));
                assertEquals(64, QuicReceiveCreditTestSupport.received(connection));
                assertEquals(40, delivered.get());
            });
        }
    }

    private static void sendFinalAndPrefix(Trace trace, QuicConnectionImpl peer, int id) throws Exception {
        trace.sendAndAwaitAck(peer, new StreamFrame(id, 52, "c".repeat(12).getBytes(US_ASCII), true));
        trace.sendAndAwaitAck(peer, new StreamFrame(id, 0, "a".repeat(40).getBytes(US_ASCII), false));
    }

    private static StreamFrame gap(int id) {
        return new StreamFrame(id, 40, "b".repeat(12).getBytes(US_ASCII), false);
    }

    private static QuicFrame followup(Case scenario, int id, Version version) {
        int local = id ^ 1;
        return switch (scenario) {
            case LATE_STREAM -> new StreamFrame(id, 64, new byte[1], false);
            case LATE_RESET -> new ResetStreamFrame(id, 0, 63);
            case UNI_STREAM -> new StreamFrame(local + 2, new byte[1], false);
            case UNI_RESET -> new ResetStreamFrame(local + 2, 0, 0);
            case UNI_STOP -> new StopSendingFrame(version, id + 2, 0L);
            case UNI_CREDIT -> new MaxStreamDataFrame(id + 2, 32);
            case UNI_BLOCKED -> new StreamDataBlockedFrame(version, local + 2, 0);
            case UNOPENED_STREAM -> new StreamFrame(local, new byte[1], false);
            case UNOPENED_STOP -> new StopSendingFrame(version, local, 0L);
            case LIMIT_STREAM -> new StreamFrame(id + 4, new byte[1], false);
            case LIMIT_RESET -> new ResetStreamFrame(id + 4, 0, 0);
            case LIMIT_STOP -> new StopSendingFrame(version, id + 4, 0L);
            case LIMIT_CREDIT -> new MaxStreamDataFrame(id + 4, 32);
            case LIMIT_BLOCKED -> new StreamDataBlockedFrame(version, id + 4, 0);
            case MAX_BIDI, MAX_UNI, BLOCKED_BIDI, BLOCKED_UNI -> countFrame(scenario.type, COUNT_LIMIT + 1);
            case UNKNOWN, DG_DISABLED -> wire(scenario.type, new byte[0]);
            case SHORT_CID -> wire(scenario.type, new byte[] { 1, 0 });
            case SHORT_CHALLENGE, SHORT_RESPONSE -> wire(scenario.type, new byte[7]);
            case SHORT_CLOSE -> wire(scenario.type, new byte[] { 0, 0, -1 });
            case SHORT_CREDIT -> wire(scenario.type, new byte[] { (byte) id, -1 });
            case DG_LIMIT, DG_LIMIT_LEN -> datagram(scenario.type, scenario.type == 48 ? "too large" : "toolarge");
            case DG_DISABLED_LEN -> datagram(scenario.type, "");
            case DG_SHORT_LEN -> wire(scenario.type, new byte[] { -1, -1, -1 });
            case DG_SHORT_PAYLOAD -> wire(scenario.type, new byte[] { 7, 's', 'h', 'o', 'r', 't' });
            case FIN -> throw new IllegalArgumentException();
        };
    }

    private static QuicFrame countFrame(int type, long count) {
        var fields = ByteBuffer.allocate(8);
        VariableLengthInteger.encode(count, fields);
        return wire(type, fields.array());
    }

    private static QuicFrame datagram(int type, String text) {
        byte[] data = text.getBytes(US_ASCII);
        if (type == 48)
            return wire(type, data);
        return wire(type, ByteBuffer.allocate(1 + data.length).put((byte) data.length).put(data).array());
    }

    private static QuicFrame wire(int type, byte[] fields) {
        // Leading PADDING supplies the header-protection sample without adding bytes after a truncated field.
        return new PingFrame() {
            @Override
            public int getFrameLength() {
                return 5 + fields.length;
            }

            @Override
            public void serialize(ByteBuffer buffer) {
                buffer.putInt(0).put((byte) type).put(fields);
            }
        };
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        final    TransportParameterTrace parameters;
        volatile boolean                 sawStop;
        volatile boolean                 sawStreamCredit;

        Trace(boolean server, QuicVersion version) {
            this(server, version, null);
        }

        Trace(boolean server, QuicVersion version, KwikApplicationReceiveGate gate) {
            super(gate);
            parameters = new TransportParameterTrace(version, server ? Role.Server : Role.Client);
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            parameters.received(time, datagram, packet);
            if (packet.getFrames().stream().anyMatch(StopSendingFrame.class::isInstance))
                sawStop = true;
            if (packet.getFrames().stream().anyMatch(MaxStreamDataFrame.class::isInstance))
                sawStreamCredit = true;
            super.received(time, datagram, packet);
        }
    }
}
