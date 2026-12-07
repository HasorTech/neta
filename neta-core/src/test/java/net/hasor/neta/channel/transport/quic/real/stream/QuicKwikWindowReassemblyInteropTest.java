/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.ByteArrayOutputStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicReceiveCreditTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

class QuicKwikWindowReassemblyInteropTest {
    private static final int WINDOW = 256 * 16385;

    @ParameterizedTest
    @CsvSource({ "V1,true,false", "V1,false,false", "V2,true,false", "V2,false,false", "V1,true,true", "V1,false,true", "V2,true,true", "V2,false,true" })
    @Timeout(45)
    void streamReassemblesAdvertisedWindowAcrossOverlapAndLatePrefix(QuicVersion version, boolean netaServer, boolean stop) throws Exception {
        var received = new ByteArrayOutputStream(WINDOW);
        var finished = new CompletableFuture<byte[]>();
        var deliveries = new AtomicInteger();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicChannel channel) {
                channel.subscribe(SubscribeMode.SYNC, event -> {
                    if (event.getData() instanceof QuicMessage message) {
                        try {
                            received.writeBytes(message.content().asByteArray());
                            if (deliveries.incrementAndGet() == 1 && stop) {
                                channel.sendStop(message.streamId(), 123);
                                finished.complete(received.toByteArray());
                            } else if (message.isFin()) {
                                finished.complete(received.toByteArray());
                            }
                        } finally {
                            message.release();
                        }
                    }
                });
            }
        };
        KwikStreamExchange.run(netaServer, version, QuicChannelMode.CHANNEL, params -> {
        }, config -> config.setTpInitialFrameMaxData(WINDOW).setTpInitialMaxStreamDataBidiRemote(WINDOW), init, new WindowTrace(), (channel, peer, trace) -> {
            byte[] data = new byte[WINDOW];
            for (int i = 0; i < data.length; i++)
                data[i] = (byte) i;
            var stream = peer.createStream(true);
            int id = stream.getStreamId();
            // Schedule the suffix as standard STREAM frames and requeue any frame Kwik reports lost.
            var resend = new java.util.function.Consumer<QuicFrame>() {
                @Override
                public void accept(QuicFrame frame) {
                    peer.send(frame, this, true);
                }
            };
            for (int start = 1; start < data.length; start += 1000) {
                int end = Math.min(start + 1000, data.length);
                boolean fin = end == data.length;
                peer.send(new StreamFrame(id, start, Arrays.copyOfRange(data, start, end), fin), resend, fin);
            }
            trace.suffixAcked.get(20, TimeUnit.SECONDS);
            for (int start = 4090; start < 8200; start += 1000) {
                trace.sendAndAwaitAck(peer, new StreamFrame(id, start, Arrays.copyOfRange(data, start, Math.min(start + 1000, 8200)), false));
            }
            assertEquals(0, deliveries.get());
            trace.sendAndAwaitAck(peer, new StreamFrame(id, 0, new byte[] { data[0] }, false));
            var actual = finished.get(5, TimeUnit.SECONDS);
            if (stop) {
                assertTrue(actual.length > 0 && actual.length < WINDOW);
                assertArrayEquals(Arrays.copyOf(data, actual.length), actual);
            } else {
                assertArrayEquals(data, actual);
            }
            channel.ping(2000).get(3, TimeUnit.SECONDS);
            if (stop)
                assertEquals(1, deliveries.get());
            assertEquals(WINDOW, QuicReceiveCreditTestSupport.received(channel));
        });
    }

    private static final class WindowTrace extends KwikApplicationPacketTrace {
        final         CompletableFuture<Void>          suffixAcked         = new CompletableFuture<>();
        private final TreeMap<Long, List<StreamFrame>> pending             = new TreeMap<>();
        private final BitSet                           acknowledgedPackets = new BitSet();
        private final BitSet                           bytes               = new BitSet(WINDOW);
        private       int                              contiguousEnd       = 1;
        private       boolean                          fin;

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            if (suffixAcked.isDone()) {
                super.sent(time, packets);
                return;
            }
            for (var packet : packets) {
                if (!(packet instanceof ShortHeaderPacket))
                    continue;
                var frames = packet.getFrames().stream().filter(StreamFrame.class::isInstance).map(StreamFrame.class::cast).toList();
                if (frames.isEmpty())
                    continue;
                if (acknowledgedPackets.get(Math.toIntExact(packet.getPacketNumber())))
                    record(frames);
                else
                    pending.put(packet.getPacketNumber(), frames);
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            if (suffixAcked.isDone()) {
                super.received(time, datagram, packet);
                return;
            }
            if (!(packet instanceof ShortHeaderPacket))
                return;
            for (var frame : packet.getFrames()) {
                if (!(frame instanceof AckFrame ack))
                    continue;
                for (var range : ack.getAcknowledgedRanges()) {
                    acknowledgedPackets.set(Math.toIntExact(range.getSmallest()), Math.toIntExact(range.getLargest() + 1));
                    var confirmed = pending.subMap(range.getSmallest(), true, range.getLargest(), true);
                    confirmed.values().forEach(this::record);
                    confirmed.clear();
                }
            }
        }

        private void record(List<StreamFrame> frames) {
            for (var frame : frames) {
                bytes.set(Math.toIntExact(frame.getOffset()), Math.toIntExact(frame.getUpToOffset()));
                fin |= frame.isFinal() && frame.getUpToOffset() == WINDOW;
            }
            contiguousEnd = bytes.nextClearBit(contiguousEnd);
            if (fin && contiguousEnd == WINDOW) {
                assertFalse(bytes.get(0));
                suffixAcked.complete(null);
            }
        }
    }
}
