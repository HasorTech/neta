/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicReceiveCreditTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.frame.*;
import tech.kwik.core.packet.PacketMetaData;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicKwikReceiveBudgetInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void sparseStreamReleasesAllPagesAfterOverflow(boolean server, QuicVersion version) throws Exception {
        int pageSize = 4096;
        int pageCount = 4096;
        int credit = pageSize * (pageCount + 1) + 1;
        KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
        }, settings -> settings.setTpInitialFrameMaxData(credit).setTpInitialMaxStreamDataBidiRemote(credit), ctx -> {
        }, new KwikApplicationPacketTrace(), (channel, peer, trace) -> {
            int id = peer.createStream(true).getStreamId();
            byte[] fragment = { 1 };
            trace.sendAndAwaitAck(peer, new StreamFrame(id, 1, fragment, false));
            assertEquals(1, QuicReceiveCreditTestSupport.retainedReassemblyPages(channel));
            // Send each sparse page from Kwik. A batch fits in one UDP packet and its ACK
            // establishes that every fragment went through Neta's receive path.
            for (int firstPage = 1; firstPage < pageCount - 1; firstPage += 64) {
                var frames = new ArrayList<QuicFrame>();
                for (int page = firstPage; page < Math.min(firstPage + 64, pageCount - 1); page++) {
                    frames.add(new StreamFrame(id, (long) page * pageSize, fragment, false));
                }
                trace.sendAndAwaitAck(peer, new FrameBatch(frames));
            }
            assertEquals(pageCount - 1, QuicReceiveCreditTestSupport.retainedReassemblyPages(channel));
            trace.sendAndAwaitAck(peer, new StreamFrame(id, (pageCount - 1) * pageSize, fragment, false));
            assertEquals(pageCount, QuicReceiveCreditTestSupport.retainedReassemblyPages(channel));
            var closed = new CompletableFuture<Void>();
            channel.onClose(c -> closed.complete(null));
            peer.send(new StreamFrame(id, pageCount * pageSize, fragment, false), lost -> {
            }, true);
            trace.assertTransportClose(1, 0);
            closed.get(3, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (QuicReceiveCreditTestSupport.retainedReassemblyPages(channel) != 0 && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(0, QuicReceiveCreditTestSupport.retainedReassemblyPages(channel));
        });
    }

    @ParameterizedTest
    @CsvSource({ "true,V1", "false,V1", "true,V2", "false,V2" })
    void redundantCreditClosesOnlyAfterBudgetIsExceeded(boolean server, QuicVersion version) throws Exception {
        try (var socket = new BudgetSocket()) {
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, tp -> {
            }, settings -> {
            }, ctx -> {
            }, socket, socket.trace, (channel, peer, trace) -> {
                socket.counting = true;
                trace.sendAndAwaitAck(peer, new MaxDataFrame(0));
                var redundant = new MaxDataFrame(0);
                for (int i = 0; i < 15; i++) {
                    trace.sendAndAwaitAck(peer, new FrameBatch(Collections.nCopies(256, redundant)));
                }
                trace.sendAndAwaitAck(peer, new MaxDataFrame(0));
                trace.sendAndAwaitAck(peer, new PingFrame());
                var closed = new CompletableFuture<Void>();
                channel.onClose(c -> closed.complete(null));
                peer.send(new FrameBatch(Collections.nCopies(384, redundant)), lost -> {
                }, true);
                trace.assertTransportClose(1, 0);
                closed.get(3, TimeUnit.SECONDS);
            });
        }
    }

    private static final class BudgetSocket extends DatagramSocket {
        private final    ThreadLocal<DatagramPacket> pending     = new ThreadLocal<>();
        private final    Set<FrameBatch>             transmitted = Collections.newSetFromMap(new IdentityHashMap<>());
        private volatile boolean                     counting;

        final KwikApplicationPacketTrace trace = new KwikApplicationPacketTrace() {
            @Override
            public synchronized void sent(Instant time, List<QuicPacket> packets) {
                var datagram = pending.get();
                pending.remove();
                if (datagram != null) {
                    for (var packet : packets) {
                        if (packet instanceof ShortHeaderPacket) {
                            for (var frame : packet.getFrames()) {
                                // A Kwik PTO can send the same batch under a fresh packet number.
                                if (frame instanceof FrameBatch batch && !transmitted.add(batch)) {
                                    return;
                                }
                            }
                        }
                    }
                    forward(datagram);
                }
                super.sent(time, packets);
            }
        };

        BudgetSocket() throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            if (!counting || (packet.getData()[packet.getOffset()] & 0xc0) != 0x40) {
                super.send(packet);
                return;
            }
            int start = packet.getOffset();
            byte[] bytes = Arrays.copyOfRange(packet.getData(), start, start + packet.getLength());
            pending.set(new DatagramPacket(bytes, bytes.length, packet.getSocketAddress()));
        }

        private void forward(DatagramPacket packet) {
            try {
                super.send(packet);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    /** Serializes a group of ordinary frames into one Kwik packet. */
    private static final class FrameBatch extends QuicFrame {
        private final List<QuicFrame> frames;
        private final int             size;

        FrameBatch(List<QuicFrame> frames) {
            this.frames = List.copyOf(frames);
            this.size = this.frames.stream().mapToInt(QuicFrame::getFrameLength).sum();
        }

        @Override
        public int getFrameLength() {
            return this.size;
        }

        @Override
        public void serialize(ByteBuffer buffer) {
            this.frames.forEach(frame -> frame.serialize(buffer));
        }

        @Override
        public void accept(FrameProcessor processor, QuicPacket packet, PacketMetaData metadata) {
            throw new UnsupportedOperationException("Outbound frame batch");
        }
    }
}
