/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.datagram;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.DatagramFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

final class KwikDatagramReception {
    private static final byte[]                  MESSAGE  = "one-way".getBytes(US_ASCII);
    private final        BlockingQueue<Sent>     sent     = new LinkedBlockingQueue<>(32);
    private final        BlockingQueue<Feedback> feedback = new LinkedBlockingQueue<>(64);
    private final        ThreadLocal<Sent>       wire     = new ThreadLocal<>();
    private final        ThreadLocal<byte[]>     payload  = new ThreadLocal<>();
    private volatile     boolean                 observing;
    private volatile     QuicFrame               expected;

    @FunctionalInterface
    interface WireSend {
        void send(DatagramPacket packet) throws IOException;
    }

    private static final class Sent {
        long nanos;
        final DatagramPacket wire;
        long number;
        final WireSend sender;

        Sent(DatagramPacket udp, WireSend sender) {
            this.sender = sender;
            byte[] data = Arrays.copyOfRange(udp.getData(), udp.getOffset(), udp.getOffset() + udp.getLength());
            wire = new DatagramPacket(data, data.length, udp.getSocketAddress());
        }
    }

    private static final class Feedback {
        final long     nanos = System.nanoTime();
        final AckFrame ack;
        final long     encodedDelay;

        Feedback(AckFrame ack, long encodedDelay) {
            this.ack = ack;
            this.encodedDelay = encodedDelay;
        }
    }

    boolean capture(DatagramPacket udp, WireSend sender) {
        if (!observing || (udp.getData()[udp.getOffset()] & 0x80) != 0) {
            return false;
        }
        wire.set(new Sent(udp, sender));
        return true;
    }

    // Kwik 0.12.4 can include a pending DATAGRAM again in a PTO probe. Release only the
    // explicitly requested frame so that the peer sees the intended packet numbers.
    void sent(List<QuicPacket> packets) {
        Sent current = wire.get();
        if (current == null) {
            return;
        }
        wire.remove();
        QuicFrame wanted = expected;
        for (var packet : packets) {
            if (packet instanceof ShortHeaderPacket && packet.getFrames().stream().anyMatch(frame -> frame == wanted)) {
                expected = null;
                current.number = packet.getPacketNumber();
                try {
                    current.nanos = System.nanoTime();
                    current.sender.send(current.wire);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
                sent.add(current);
                return;
            }
        }
    }

    void decrypted(String label, byte[] cleartext) {
        if (observing && label.equals("Decrypted payload")) {
            payload.set(cleartext);
        }
    }

    void received(QuicPacket packet) {
        byte[] cleartext = payload.get();
        payload.remove();
        if (!observing || !(packet instanceof ShortHeaderPacket) || cleartext == null) {
            return;
        }
        ByteBuffer bytes = ByteBuffer.wrap(cleartext);
        for (var frame : packet.getFrames()) {
            if (frame instanceof AckFrame ack) {
                try {
                    ByteBuffer fields = bytes.duplicate();
                    fields.get(); // ACK frame type.
                    assertEquals(ack.getLargestAcknowledged(), VariableLengthInteger.parseLong(fields));
                    long encodedDelay = VariableLengthInteger.parseLong(fields);
                    new AckFrame().parse(bytes, new NullLogger()); // Advance through the ACK ranges.
                    feedback.add(new Feedback(ack, encodedDelay));
                } catch (Exception failure) {
                    throw new AssertionError("Cannot read ACK delay from authenticated payload", failure);
                }
            } else {
                bytes.position(bytes.position() + frame.getFrameLength());
            }
        }
    }

    void verify(boolean delay, QuicConnectionImpl peer, BlockingQueue<String> deliveries, int exponent) throws Exception {
        observing = true;
        try {
            Sent original = send(peer, new DatagramFrame(MESSAGE));
            Feedback first = awaitAck(original, delay);
            assertEquals("one-way", deliveries.poll(3, TimeUnit.SECONDS));
            if (delay) {
                // The decoded ACK getter rounds to milliseconds. Use the authenticated wire value.
                long micros = first.encodedDelay << exponent;
                assertTrue(micros >= 40_000 - (1L << exponent), "ACK delay in microseconds: " + micros);
                assertTrue(micros <= TimeUnit.NANOSECONDS.toMicros(first.nanos - original.nanos) + 10, "delay exceeded UDP round trip");
                send(peer, new DatagramFrame(new byte[0]));
                assertEquals("", deliveries.poll(3, TimeUnit.SECONDS));
            } else {
                original.sender.send(original.wire);
                original.sender.send(original.wire);
                awaitAck(send(peer, new PingFrame()), false);
                assertTrue(deliveries.isEmpty(), "duplicate UDP packets delivered data again");
                Sent fresh = send(peer, new DatagramFrame(MESSAGE));
                assertTrue(fresh.number > original.number);
                awaitAck(fresh, false);
                assertEquals("one-way", deliveries.poll(3, TimeUnit.SECONDS));
                assertTrue(deliveries.isEmpty());
            }
        } finally {
            observing = false;
        }
    }

    private Sent send(QuicConnectionImpl peer, QuicFrame frame) throws InterruptedException {
        expected = frame;
        peer.send(frame, lost -> {
        }, true);
        Sent packet = sent.poll(3, TimeUnit.SECONDS);
        assertNotNull(packet, "Kwik did not send the expected frame");
        return packet;
    }

    private Feedback awaitAck(Sent sent, boolean largest) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (true) {
            var result = feedback.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            assertNotNull(result, "Missing ACK for " + sent.number);
            if (largest ? result.ack.getLargestAcknowledged() == sent.number : result.ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(sent.number))) {
                return result;
            }
        }
    }
}
