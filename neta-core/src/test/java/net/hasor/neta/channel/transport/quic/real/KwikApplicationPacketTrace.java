/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.QuicFrame;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class KwikApplicationPacketTrace extends NullLogger {
    final         List<QuicPacket> sent     = new ArrayList<>();
    private final List<QuicPacket> received = new ArrayList<>();

    private final KwikTransportCloseTrace closeTrace = new KwikTransportCloseTrace();
    private       Long                    closeTrigger;
    private       boolean                 transportCloseObserved;

    private final KwikApplicationReceiveGate receiveGate;

    public KwikApplicationPacketTrace() {
        this(null);
    }

    public KwikApplicationPacketTrace(KwikApplicationReceiveGate receiveGate) {
        this.receiveGate = receiveGate;
    }

    @Override
    public void secret(String label, byte[] value) {
        if (this.receiveGate != null) {
            this.receiveGate.secret(label, value);
        }
    }

    @Override
    public void decrypted(String label, byte[] payload) {
        closeTrace.decrypted(label, payload);
    }

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        for (var packet : packets)
            if (packet instanceof ShortHeaderPacket)
                sent.add(packet);
        notifyAll();
    }

    @Override
    public synchronized void received(Instant time, int datagram, QuicPacket packet) {
        if (this.receiveGate != null) {
            this.receiveGate.received(packet);
        }
        Long trigger = closeTrace.takeTrigger();
        if (packet instanceof ShortHeaderPacket) {
            received.add(packet);
            if (!transportCloseObserved && packet.getFrames().stream().anyMatch(frame -> frame instanceof ConnectionCloseFrame close && close.getFrameType() == 0x1c)) {
                closeTrigger = trigger;
                transportCloseObserved = true;
            }
        }
        notifyAll();
    }

    public synchronized void sendAndAwaitAck(QuicConnectionImpl peer, QuicFrame frame) throws Exception {
        peer.send(frame, lost -> {
        }, true);
        await(() -> sent.stream().filter(p -> p.getFrames().stream().anyMatch(f -> f == frame)).anyMatch(p -> received.stream().flatMap(r -> r.getFrames().stream()).anyMatch(f -> f instanceof AckFrame ack && ack.getAcknowledgedRanges().stream().anyMatch(range -> range.contains(p.getPacketNumber())))));
    }

    public synchronized void assertTransportClose(long error, long frameType) throws Exception {
        awaitReceived(frame -> frame instanceof ConnectionCloseFrame);
        var close = received.stream().flatMap(packet -> packet.getFrames().stream()).filter(ConnectionCloseFrame.class::isInstance).map(ConnectionCloseFrame.class::cast).findFirst().orElseThrow();
        assertEquals(0x1c, close.getFrameType());
        assertEquals(error, close.getErrorCode());
        assertEquals(Long.valueOf(frameType), closeTrigger, "trigger in authenticated transport close");
    }

    public synchronized List<QuicPacket> sentPackets() {
        return List.copyOf(this.sent);
    }

    public synchronized boolean hasSent(Predicate<QuicFrame> predicate) {
        return sent.stream().flatMap(packet -> packet.getFrames().stream()).anyMatch(predicate);
    }

    public synchronized void awaitSent(Predicate<QuicFrame> predicate) throws Exception {
        await(() -> hasSent(predicate));
    }

    public synchronized void awaitReceived(Predicate<QuicFrame> predicate) throws Exception {
        await(() -> received.stream().flatMap(packet -> packet.getFrames().stream()).anyMatch(predicate));
    }

    private void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!done.getAsBoolean()) {
            long remaining = deadline - System.nanoTime();
            assertTrue(remaining > 0, () -> "sent " + sent + ", received " + received);
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
    }
}
