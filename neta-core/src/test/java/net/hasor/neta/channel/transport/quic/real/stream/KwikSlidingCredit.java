/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicReceiveCreditTestSupport;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import tech.kwik.core.QuicStream;
import tech.kwik.core.frame.*;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

final class KwikSlidingCredit {
    private enum Limit {
        CONNECTION(680, 700),
        STREAM(630, 650),
        BIDI(101, 102),
        UNI(101, 102);

        final long older;
        final long newer;

        Limit(long older, long newer) {
            this.older = older;
            this.newer = newer;
        }
    }

    private final int                 streamId;
    private final Map<Long, Long>     sentEnds   = new HashMap<>();
    private final Map<Long, AckFrame> shared     = new HashMap<>();
    private final Map<Limit, Long>    accepted   = new HashMap<>();
    private final Map<Limit, Long>    droppedOld = new HashMap<>();
    private final Map<Limit, Long>    droppedNew = new HashMap<>();
    private final List<String>        stale      = new ArrayList<>();
    private       PingFrame           ping;
    private       long                pingNumber;
    private       long                pingStart;
    private       boolean             measurePing;
    private final List<AckFrame>      pingAcks   = new ArrayList<>();
    private final Map<Long, Long>     delays     = new HashMap<>();
    private final Map<Long, Long>     arrivals   = new HashMap<>();
    private final ThreadLocal<byte[]> payload    = new ThreadLocal<>();
    private       int                 exponent;

    KwikSlidingCredit(int streamId) {
        this.streamId = streamId;
    }

    void recordPlaintext(byte[] bytes) {
        payload.set(bytes);
    }

    private long readAckDelay(byte[] cleartext, QuicPacket packet, AckFrame target) {
        assertNotNull(cleartext, "authenticated packet payload");
        ByteBuffer fields = ByteBuffer.wrap(cleartext);
        try {
            for (var frame : packet.getFrames()) {
                if (frame == target) {
                    fields.get(); // ACK frame type.
                    assertEquals(target.getLargestAcknowledged(), VariableLengthInteger.parseLong(fields));
                    return VariableLengthInteger.parseLong(fields) << exponent;
                }
                if (frame instanceof AckFrame)
                    new AckFrame().parse(fields, new NullLogger());
                else
                    fields.position(fields.position() + frame.getFrameLength());
            }
        } catch (Exception failure) {
            throw new AssertionError("Cannot read delay from authenticated ACK", failure);
        }
        throw new AssertionError("ACK missing from authenticated packet");
    }

    synchronized void sent(QuicPacket packet, long nanos) {
        if (!(packet instanceof ShortHeaderPacket))
            return;
        for (var frame : packet.getFrames()) {
            if (frame instanceof StreamFrame data && data.getStreamId() == streamId) {
                sentEnds.put(packet.getPacketNumber(), data.getOffset() + data.getLength());
            }
            if (frame == ping && pingNumber < 0) {
                pingNumber = packet.getPacketNumber();
                pingStart = nanos;
            }
        }
        notifyAll();
    }

    synchronized boolean discard(QuicPacket packet) {
        byte[] cleartext = payload.get();
        payload.remove();
        if (!(packet instanceof ShortHeaderPacket))
            return false;
        Map<Limit, Long> limits = new EnumMap<>(Limit.class);
        AckFrame ack = null;
        for (var frame : packet.getFrames()) {
            if (frame instanceof MaxDataFrame max)
                limits.put(Limit.CONNECTION, max.getMaxData());
            if (frame instanceof MaxStreamDataFrame max && max.getStreamId() == streamId)
                limits.put(Limit.STREAM, max.getMaxData());
            if (frame instanceof MaxStreamsFrame max)
                limits.put(max.isAppliesToBidirectional() ? Limit.BIDI : Limit.UNI, max.getMaxStreams());
            if (frame instanceof AckFrame got)
                ack = got;
        }
        long pn = packet.getPacketNumber();
        boolean drop = false;
        for (var entry : limits.entrySet()) {
            var kind = entry.getKey();
            long value = entry.getValue();
            if (value == kind.older) {
                if (pn > droppedNew.getOrDefault(kind, Long.MAX_VALUE))
                    stale.add(kind + " in " + pn);
                drop |= droppedOld.putIfAbsent(kind, pn) == null;
            }
            if (value == kind.newer)
                drop |= droppedNew.putIfAbsent(kind, pn) == null;
        }
        if (!drop) {
            limits.forEach((kind, value) -> {
                if (value != kind.newer || pn > droppedNew.get(kind))
                    accepted.merge(kind, value, Math::max);
            });
            if (ack != null && limits.containsKey(Limit.CONNECTION))
                shared.put(limits.get(Limit.CONNECTION), ack);
            if (ack != null && measurePing) {
                pingAcks.add(ack);
                long largest = ack.getLargestAcknowledged();
                long arrival = System.nanoTime();
                delays.putIfAbsent(largest, readAckDelay(cleartext, packet, ack));
                arrivals.putIfAbsent(largest, arrival);
            }
        }
        notifyAll();
        return drop;
    }

    void exercise(QuicConnectionImpl peer, QuicStream stream, QuicChannel channel, QuicSoConfig settings, long peerLimit, int exponent, KwikApplicationReceiveGate gate) throws Exception {
        this.exponent = exponent;
        gate.arm(peer, (packet, size) -> discard(packet));
        settings.setTpInitialMaxStreamDataBidiRemote(512);
        for (int end = 64; end <= 512; end += 64) {
            stream.getOutputStream().write(new byte[64]);
            stream.getOutputStream().flush();
            final long offset = end;
            synchronized (this) {
                await(() -> accepted.getOrDefault(Limit.CONNECTION, 0L) >= offset + 128 && accepted.getOrDefault(Limit.STREAM, 0L) >= offset + 64);
                assertEquals(offset + 128, accepted.get(Limit.CONNECTION));
                assertEquals(offset + 64, accepted.get(Limit.STREAM));
            }
        }
        synchronized (this) {
            assertTrue(sentEnds.entrySet().stream().anyMatch(e -> {
                var ack = shared.get(e.getValue() + 128);
                return ack != null && ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(e.getKey()));
            }), "missing STREAM ACK carried with the corresponding MAX_DATA");
        }
        verifyPingDelay(peer);
        var local = channel.findStream(streamId);
        assertEquals(512, QuicReceiveCreditTestSupport.received(channel));
        assertEquals(640, channel.getMaxDataSize());
        assertEquals(576, local.getMaxDataSize());
        assertEquals(peerLimit, channel.getQuicMonitor().getNegotiationMaxData());
        assertThrows(IllegalArgumentException.class, () -> channel.sendMaxDataSize(639));
        assertThrows(IllegalArgumentException.class, () -> local.sendMaxDataSize(575));
        for (boolean newer : new boolean[] { false, true }) {
            channel.sendMaxDataSize(newer ? 700 : 680).get(3, TimeUnit.SECONDS);
            local.sendMaxDataSize(newer ? 650 : 630).get(3, TimeUnit.SECONDS);
            channel.upgradeBidiStreams(1).get(3, TimeUnit.SECONDS);
            channel.upgradeUniStreams(1).get(3, TimeUnit.SECONDS);
            synchronized (this) {
                await(() -> (newer ? droppedNew : droppedOld).size() == Limit.values().length);
            }
        }
        synchronized (this) {
            await(() -> Arrays.stream(Limit.values()).allMatch(kind -> accepted.getOrDefault(kind, 0L) == kind.newer));
        }
        assertEquals(700, channel.getMaxDataSize());
        assertEquals(650, local.getMaxDataSize());
        assertEquals(peerLimit, channel.getQuicMonitor().getNegotiationMaxData());
        for (int i = 0; i < 5; i++)
            channel.ping(2000).get(3, TimeUnit.SECONDS);
        synchronized (this) {
            assertTrue(stale.isEmpty(), stale::toString);
        }
    }

    private synchronized void verifyPingDelay(QuicConnectionImpl peer) throws Exception {
        measurePing = true;
        boolean positive = false;
        for (int i = 0; i < 4; i++) {
            pingNumber = -1;
            ping = new PingFrame();
            peer.send(ping, lost -> {
            }, true);
            await(() -> pingNumber >= 0 && pingAcks.stream().anyMatch(ack -> ack.getAcknowledgedRanges().stream().anyMatch(r -> r.contains(pingNumber))));
            if (!delays.containsKey(pingNumber))
                continue;
            long elapsed = TimeUnit.NANOSECONDS.toMicros(arrivals.get(pingNumber) - pingStart);
            long delay = delays.get(pingNumber);
            assertTrue(delay <= elapsed + 10, "ACK delay " + delay + " exceeds RTT " + elapsed);
            positive |= delay > 0;
        }
        measurePing = false;
        assertTrue(positive, "all four PING ACK delays were zero");
    }

    private void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean()) {
            long remaining = deadline - System.nanoTime();
            assertTrue(remaining > 0, "peer credit=" + accepted + ", dropped=" + droppedOld + "/" + droppedNew + ", ping=" + pingNumber);
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
    }
}
