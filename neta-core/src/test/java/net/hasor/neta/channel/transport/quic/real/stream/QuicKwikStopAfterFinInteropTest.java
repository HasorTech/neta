/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannelMode;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationPacketTrace;
import net.hasor.neta.channel.transport.quic.real.KwikDeferredDatagramSocket;
import net.hasor.neta.channel.transport.quic.real.KwikStreamExchange;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.QuicStream;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.*;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class QuicKwikStopAfterFinInteropTest {
    private enum Mode {
        MESSAGE,
        CHILD,
        WITHHOLD_PREFIX
    }

    @ParameterizedTest
    @CsvSource({ "true,V1,MESSAGE", "true,V2,MESSAGE", "false,V1,MESSAGE", "false,V2,MESSAGE", "true,V1,CHILD", "true,V2,CHILD", "false,V1,CHILD", "false,V2,CHILD", "true,V1,WITHHOLD_PREFIX", "true,V2,WITHHOLD_PREFIX", "false,V1,WITHHOLD_PREFIX", "false,V2,WITHHOLD_PREFIX" })
    void handlesDelayedStopAfterFin(boolean server, QuicVersion version, Mode mode) throws Exception {
        var reverse = new CompletableFuture<String>();
        ProtoInitializer init = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder(new LineBasedFrameHandler());
                ctx.addLast(new StringDuplex());
                stream.subscribe(event -> {
                    if (event.getData() instanceof String text)
                        reverse.complete(text);
                });
            }
        };
        try (var socket = new StreamSocket(Version.of(version), server ? Role.Server : Role.Client)) {
            var trace = new Trace(socket);
            var channelMode = mode == Mode.CHILD ? QuicChannelMode.STREAM : QuicChannelMode.CHANNEL;
            KwikStreamExchange.run(server, version, channelMode, init, socket, trace, (connection, peer, log) -> {
                int id = server ? 1 : 0;
                var incoming = new CompletableFuture<QuicStream>();
                peer.setPeerInitiatedStreamCallback(incoming::complete);
                var stop = new StopSendingFrame(Version.of(version), id, 123L);
                var first = new AtomicBoolean(true);
                Set<Long> withheld = new ConcurrentSkipListSet<>();
                Set<Long> accepted = new ConcurrentSkipListSet<>();
                trace.peer = peer;
                socket.arm(peer.getSourceConnectionId().length, packet -> {
                    boolean prefix = packet.getFrames().stream().anyMatch(f -> f instanceof StreamFrame data && data.getStreamId() == id && data.getOffset() == 0 && data.getLength() > 0);
                    if (prefix && first.getAndSet(false)) {
                        peer.send(stop, lost -> {
                        }, true);
                        trace.held.orTimeout(3, TimeUnit.SECONDS).join();
                    }
                    if (prefix && mode == Mode.WITHHOLD_PREFIX) {
                        // Deliver STREAM bytes to Kwik while omitting this packet from its ACK generator.
                        withheld.add(packet.getPacketNumber());
                        trace.withheldStreams.add(packet);
                        return true;
                    }
                    if (packet.getFrames().stream().anyMatch(f -> f instanceof StreamFrame data && data.getStreamId() == id)) {
                        accepted.add(packet.getPacketNumber());
                    }
                    return false;
                });
                if (mode == Mode.CHILD) {
                    var child = connection.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
                    var writing = child.sendRawData(new byte[2300]);
                    child.shutdownOutput().get(3, TimeUnit.SECONDS);
                    writing.get(3, TimeUnit.SECONDS);
                    assertTrue(child.isOutputClosed());
                    assertFalse(child.isInputClosed());
                    child.shutdownOutput().get(3, TimeUnit.SECONDS);
                    assertThrows(ExecutionException.class, () -> child.sendRawData(new byte[1]).get(3, TimeUnit.SECONDS));
                } else {
                    assertEquals(id, connection.allocateBidiStreamId());
                    connection.sendData(QuicMessage.of(id, ByteBuf.wrap(new byte[2300]), true)).get(3, TimeUnit.SECONDS);
                }
                var stream = incoming.get(3, TimeUnit.SECONDS);
                assertArrayEquals(new byte[2300], stream.getInputStream().readAllBytes());
                assertTrue(accepted.contains(trace.fin.get(3, TimeUnit.SECONDS)));
                trace.sendAndAwaitAck(peer, ackAndPing(accepted));
                trace.releaseStop = true;
                socket.sendHeld(trace.held.get(3, TimeUnit.SECONDS));
                trace.sendAndAwaitAck(peer, new PingFrame());
                if (!trace.heldStopAcknowledged)
                    trace.sendAndAwaitAck(peer, stop);
                if (mode == Mode.WITHHOLD_PREFIX) {
                    trace.awaitReceived(f -> f instanceof ResetStreamFrame);
                    assertFalse(withheld.isEmpty());
                } else if (mode == Mode.CHILD) {
                    stream.getOutputStream().write("reply\n".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                    stream.getOutputStream().flush();
                    assertEquals("reply", reverse.get(3, TimeUnit.SECONDS));
                }
                connection.ping(2000).get(3, TimeUnit.SECONDS);
                if (mode != Mode.WITHHOLD_PREFIX)
                    trace.assertNoResetFor(80);
                trace.verify(id, mode == Mode.WITHHOLD_PREFIX, withheld);
            });
        }
    }

    private static QuicFrame ackAndPing(Set<Long> numbers) {
        var acks = numbers.stream().map(AckFrame::new).toList();
        return new PingFrame() {
            @Override
            public void serialize(ByteBuffer buffer) {
                acks.forEach(ack -> ack.serialize(buffer));
                super.serialize(buffer);
            }

            @Override
            public int getFrameLength() {
                return 1 + acks.stream().mapToInt(AckFrame::getFrameLength).sum();
            }
        };
    }

    private static final class Trace extends KwikApplicationPacketTrace {
        final    StreamSocket                             socket;
        final    ConcurrentLinkedQueue<ShortHeaderPacket> withheldStreams = new ConcurrentLinkedQueue<>();
        volatile QuicConnectionImpl                       peer;
        final    CompletableFuture<DatagramPacket>        held            = new CompletableFuture<>();
        final    CompletableFuture<Long>                  fin             = new CompletableFuture<>();
        volatile boolean                                  heldStopAcknowledged;
        final    java.util.ArrayList<ResetStreamFrame>    resets          = new java.util.ArrayList<>();
        volatile long                                     heldNumber;
        volatile boolean                                  releaseStop;

        Trace(StreamSocket socket) {
            this.socket = socket;
        }

        @Override
        public void secret(String label, byte[] secret) {
            if (label.equals(socket.sender.name() + "ApplicationTrafficSecret: "))
                socket.keys = new Aes128Gcm(socket.version, socket.sender, false, secret, null, new NullLogger());
        }

        @Override
        public synchronized void sent(Instant time, List<QuicPacket> packets) {
            super.sent(time, packets);
            var datagram = socket.takeHeld();
            if (datagram == null)
                return;
            for (var packet : packets) {
                if (!releaseStop && packet.getFrames().stream().anyMatch(StopSendingFrame.class::isInstance)) {
                    heldNumber = packet.getPacketNumber();
                    held.complete(datagram);
                    return;
                }
            }
            try {
                socket.sendHeld(datagram);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public synchronized void received(Instant time, int datagram, QuicPacket packet) {
            // Deliver withheld bytes on Kwik's receive thread without passing their packets
            // through the ACK generator. Later genuine packets still use normal processing.
            ShortHeaderPacket pending;
            while ((pending = withheldStreams.poll()) != null) {
                for (var frame : pending.getFrames()) {
                    if (frame instanceof StreamFrame data)
                        peer.process(data, pending, null);
                }
            }
            for (var f : packet.getFrames()) {
                if (f instanceof StreamFrame data && data.isFinal())
                    fin.complete(packet.getPacketNumber());
                if (f instanceof ResetStreamFrame reset)
                    resets.add(reset);
                if (held.isDone() && f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(heldNumber))) {
                    heldStopAcknowledged = true;
                }
            }
            super.received(time, datagram, packet);
        }

        synchronized void assertNoResetFor(int millis) throws InterruptedException {
            long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            long remaining;
            while (resets.isEmpty() && (remaining = until - System.nanoTime()) > 0) {
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            assertTrue(resets.isEmpty());
        }

        synchronized void verify(int id, boolean expectReset, Set<Long> withheld) {
            assertEquals(expectReset, !resets.isEmpty());
            for (var reset : resets) {
                assertEquals(id, reset.getStreamId());
                assertEquals(123, reset.getErrorCode());
                assertEquals(2300, reset.getFinalSize());
            }
            for (var p : sentPackets()) {
                for (var f : p.getFrames()) {
                    if (f instanceof AckFrame ack) {
                        assertTrue(withheld.stream().noneMatch(n -> ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(n))));
                    }
                }
            }
        }
    }

    private static final class StreamSocket extends KwikDeferredDatagramSocket {
        final            Version                      version;
        final            Role                         sender;
        volatile         Aes128Gcm                    keys;
        private volatile Predicate<ShortHeaderPacket> discard;
        private          int                          cidLength;
        private          long                         largest;

        StreamSocket(Version version, Role sender) throws IOException {
            super(false);
            this.version = version;
            this.sender = sender;
        }

        void arm(int length, Predicate<ShortHeaderPacket> filter) {
            assertNotNull(keys);
            cidLength = length;
            discard = filter;
        }

        @Override
        protected boolean shouldDefer(DatagramPacket packet) {
            return discard != null;
        }

        DatagramPacket takeHeld() {
            return take();
        }

        void sendHeld(DatagramPacket packet) throws IOException {
            forward(packet);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            do {
                datagram.setLength(capacity);
                super.receive(datagram);
            } while (drop(datagram));
        }

        private boolean drop(DatagramPacket datagram) throws IOException {
            var filter = discard;
            int start = datagram.getOffset();
            if (filter == null || (datagram.getData()[start] & 0x80) != 0)
                return false;

            var packet = new ShortHeaderPacket(version);
            try {
                byte[] copy = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
                packet.parse(ByteBuffer.wrap(copy), keys, largest, new NullLogger(), cidLength);
            } catch (Exception failure) {
                throw new IOException("Cannot authenticate stream fixture datagram", failure);
            }
            largest = Math.max(largest, packet.getPacketNumber());
            return filter.test(packet);
        }
    }
}
