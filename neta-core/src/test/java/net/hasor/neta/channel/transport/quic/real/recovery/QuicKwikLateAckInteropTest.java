/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.recovery;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aead;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class QuicKwikLateAckInteropTest {
    @ParameterizedTest
    @CsvSource({ "true,V1,true", "true,V2,true", "false,V1,true", "false,V2,true", "true,V1,false", "true,V2,false", "false,V1,false", "false,V2,false" })
    void lateOriginalAckRetiresStreamData(boolean server, QuicVersion version, boolean pto) throws Exception {
        var echoed = new CompletableFuture<String>();
        try (var socket = new StreamGate(version, pto, server ? Role.Server : Role.Client)) {
            var trace = new AckTrace(socket);
            KwikStreamExchange.run(server, version, QuicChannelMode.STREAM, ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> echoed.complete((String) event.getData()));
                }
            }, socket, trace, (channel, peer, log) -> {
                String payload = pto ? "late-ack" : "q".repeat(32768);
                peer.setPeerInitiatedStreamCallback(stream -> {
                    try {
                        var output = stream.getOutputStream();
                        output.write(stream.getInputStream().readNBytes(payload.length() + 1));
                        output.close();
                    } catch (IOException failure) {
                        echoed.completeExceptionally(failure);
                    }
                });
                channel.ping(3000).get(4, TimeUnit.SECONDS);
                var stream = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                socket.arm(peer, stream.getStreamId());
                if (pto) {
                    stream.sendData(payload + "\n").get(3, TimeUnit.SECONDS);
                } else {
                    stream.sendData(payload.substring(0, 256)).get(3, TimeUnit.SECONDS);
                    socket.held.get(3, TimeUnit.SECONDS);
                    for (int i = 0; i < 8; i++)
                        channel.ping(3000);
                }
                long original = socket.held.get(3, TimeUnit.SECONDS);
                long copy = socket.copy.get(5, TimeUnit.SECONDS);
                assertTrue(copy > original);
                if (pto) {
                    // The gate withholds newer packets. Kwik may defer its ACK until another
                    // packet arrives, so acknowledge the original once Kwik has received it.
                    log.awaitReceived(frame -> frame instanceof StreamFrame data && data.getStreamId() == stream.getStreamId() && data.getOffset() == 0);
                    if (!socket.ackedOriginal) {
                        peer.send(new AckFrame(original), lost -> {
                        }, true);
                    }
                } else {
                    // Wake the receive gate even if Kwik sent the threshold ACK after the first burst ended.
                    for (int i = 0; i < 6 && !socket.ackedOriginal; i++)
                        channel.ping(3000).get(4, TimeUnit.SECONDS);
                }
                log.awaitSent(frame -> frame instanceof AckFrame ack && covers(ack, original));
                if (pto) {
                    try {
                        assertTrue(socket.probe.get(4, TimeUnit.SECONDS) > copy);
                    } catch (java.util.concurrent.TimeoutException timeout) {
                        throw new AssertionError("Missing PTO PING after original " + original + " and copy " + copy + "; packets " + socket.history, timeout);
                    }
                } else
                    assertTrue(socket.thresholdBeforeOriginal);
                var later = new ArrayList<Future<Long>>();
                for (int i = 0; i < 6; i++)
                    later.add(channel.ping(3000));
                for (var ping : later)
                    ping.get(4, TimeUnit.SECONDS);
                log.awaitSent(frame -> frame instanceof AckFrame ack && ack.getLargestAcknowledged() >= copy + 3);
                assertFalse(log.hasSent(frame -> frame instanceof AckFrame ack && covers(ack, copy)));
                if (!pto) {
                    String suffix = payload.substring(256) + "\n";
                    for (int offset = 0; offset < suffix.length(); offset += 1024) {
                        stream.sendData(suffix.substring(offset, Math.min(offset + 1024, suffix.length()))).get(3, TimeUnit.SECONDS);
                    }
                }
                stream.shutdownOutput().get(3, TimeUnit.SECONDS);
                assertEquals(payload, echoed.get(4, TimeUnit.SECONDS));
                assertEquals(0, socket.extraCopies.get());
            });
        }
    }

    private static boolean covers(AckFrame ack, long number) {
        return ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(number));
    }

    private static final class AckTrace extends KwikApplicationPacketTrace {
        private final StreamGate socket;

        AckTrace(StreamGate socket) {
            this.socket = socket;
        }

        @Override
        public void secret(String label, byte[] secret) {
            if (label.equals(socket.sender.name() + "ApplicationTrafficSecret: ")) {
                socket.inbound = new Aes128Gcm(socket.version, socket.sender, false, secret, null, new NullLogger());
            }
        }

        @Override
        public void sent(Instant time, List<QuicPacket> packets) {
            if (socket.streamId >= 0)
                packets.forEach(packet -> socket.record("Kwik", packet));
            if (socket.held.isDone()) {
                long original = socket.held.join();
                for (var packet : packets) {
                    if (!(packet instanceof ShortHeaderPacket))
                        continue;
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof AckFrame ack) {
                            if (covers(ack, original))
                                socket.ackedOriginal = true;
                            else if (!socket.ackedOriginal && ack.getLargestAcknowledged() >= original + 3) {
                                socket.thresholdBeforeOriginal = true;
                            }
                        }
                    }
                }
            }
            super.sent(time, packets);
        }
    }

    private static final class StreamGate extends DatagramSocket {
        final            CompletableFuture<Long> held        = new CompletableFuture<>();
        final            CompletableFuture<Long> copy        = new CompletableFuture<>();
        final            CompletableFuture<Long> probe       = new CompletableFuture<>();
        final            AtomicInteger           extraCopies = new AtomicInteger();
        final            Version                 version;
        final            boolean                 pto;
        volatile         boolean                 ackedOriginal;
        volatile         boolean                 thresholdBeforeOriginal;
        private          boolean                 released;
        private volatile Aead                    inbound;
        final            Role                    sender;
        private volatile long                    streamId    = -1;
        private          int                     cidLength;
        private          long                    largest;
        private          byte[]                  original;
        private          SocketAddress           originalAddress;
        private          boolean                 replayAfterReceive;

        StreamGate(QuicVersion version, boolean pto, Role sender) throws IOException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.version = Version.of(version);
            this.pto = pto;
            this.sender = sender;
        }

        final java.util.concurrent.ConcurrentLinkedDeque<String> history = new java.util.concurrent.ConcurrentLinkedDeque<>();

        void record(String source, QuicPacket packet) {
            history.addLast(source + " " + packet.getPacketNumber() + " " + packet.getFrames());
            if (history.size() > 64)
                history.pollFirst();
        }

        void arm(QuicConnectionImpl peer, long streamId) {
            cidLength = peer.getSourceConnectionId().length;
            this.streamId = streamId;
            assertNotNull(inbound);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            if (replayAfterReceive && !released) {
                System.arraycopy(original, 0, datagram.getData(), datagram.getOffset(), original.length);
                datagram.setLength(original.length);
                datagram.setSocketAddress(originalAddress);
                released = true;
                return;
            }
            int capacity = datagram.getLength();
            for (; ; ) {
                datagram.setLength(capacity);
                super.receive(datagram);
                int start = datagram.getOffset();
                if (streamId < 0 || (datagram.getData()[start] & 0x80) != 0)
                    return;
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                var packet = new ShortHeaderPacket(version);
                try {
                    packet.parse(ByteBuffer.wrap(bytes.clone()), inbound, largest, new NullLogger(), cidLength);
                } catch (Exception failure) {
                    held.completeExceptionally(failure);
                    copy.completeExceptionally(failure);
                    throw new IOException("Cannot decode the short packet on the test path", failure);
                }
                long number = packet.getPacketNumber();
                largest = Math.max(largest, number);
                record("Neta", packet);
                boolean firstStreamBytes = packet.getFrames().stream().anyMatch(frame -> frame instanceof StreamFrame stream && stream.getStreamId() == streamId && stream.getOffset() == 0);
                if (firstStreamBytes) {
                    if (original == null) {
                        original = bytes;
                        originalAddress = datagram.getSocketAddress();
                        held.complete(number);
                        continue;
                    }
                    if (!copy.isDone()) {
                        copy.complete(number);
                        if (pto || thresholdBeforeOriginal) {
                            System.arraycopy(original, 0, datagram.getData(), start, original.length);
                            datagram.setLength(original.length);
                            released = true;
                            return;
                        }
                        continue;
                    }
                    if (ackedOriginal)
                        extraCopies.incrementAndGet();
                    continue;
                }
                if (!released && copy.isDone() && thresholdBeforeOriginal) {
                    // Deliver the triggering packet first, then replay the original on the next receive.
                    replayAfterReceive = true;
                }
                // The PTO PING can arrive while Kwik is still scheduling the ACK for the replay.
                if (pto && held.isDone() && !probe.isDone()) {
                    if (copy.isDone() && number > copy.join() && packet.getFrames().stream().anyMatch(PingFrame.class::isInstance)) {
                        probe.complete(number);
                    } else {
                        // An ACK for a newer packet can mark the withheld copy lost and disarm PTO.
                        // Only the original STREAM should elicit feedback before the no-data probe.
                        continue;
                    }
                }
                return;
            }
        }
    }
}
