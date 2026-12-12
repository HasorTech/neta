/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.stream;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.channel.transport.quic.QuicWriteCreditTestSupport;
import net.hasor.neta.channel.transport.quic.real.KwikApplicationReceiveGate;
import tech.kwik.core.frame.*;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

final class KwikSharedCredit {
    enum Scenario {
        SHARED,
        LOSS,
        CLOSE,
        PRIORITY,
        BLOCK_HIGH
    }

    private final Scenario                       scenario;
    private final int                            firstId;
    private final TreeMap<Long, List<QuicFrame>> packets      = new TreeMap<>();
    private final BitSet                         first        = new BitSet(32);
    private final BitSet                         second       = new BitSet(32);
    private final Set<Integer>                   blocked      = new HashSet<>();
    private       boolean                        droppedConnection;
    private       boolean                        droppedStream;
    private       int                            blockedAt25;
    private       int                            firstResumed = -1;

    KwikSharedCredit(int firstId, Scenario scenario) {
        this.firstId = firstId;
        this.scenario = scenario;
    }

    void exercise(QuicChannel channel, QuicConnectionImpl peer, boolean mux, KwikApplicationReceiveGate gate) throws Exception {
        gate.arm(peer, (packet, size) -> receive(packet));
        byte[] a = "a".repeat(32).getBytes(US_ASCII);
        byte[] b = "b".repeat(32).getBytes(US_ASCII);
        boolean priority = scenario == Scenario.PRIORITY || scenario == Scenario.BLOCK_HIGH;
        Future<?> writeA;
        Future<?> writeB;
        if (mux) {
            var one = QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(a), scenario != Scenario.CLOSE);
            var two = QuicMessage.of(channel.allocateBidiStreamId(), ByteBuf.wrap(b), true);
            writeA = channel.sendData(priority ? one.withPriority(7) : one);
            writeB = channel.sendData(priority ? two.withPriority(0) : two);
        } else {
            var one = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            var two = channel.newBidiStreamAsync().get(3, TimeUnit.SECONDS);
            if (priority) {
                one.setPriority(7);
                two.setPriority(0);
                assertEquals(7, one.getPriority());
                assertEquals(0, two.getPriority());
            }
            writeA = one.sendRawData(a);
            writeB = two.sendRawData(b);
        }
        await(() -> first.cardinality() + second.cardinality() == 25 && Math.min(first.cardinality(), second.cardinality()) == 8 && blockedAt25 >= 2);
        assertFalse(writeA.isDone());
        assertFalse(writeB.isDone());
        if (scenario == Scenario.CLOSE) {
            var tail = ByteBuf.wrap(new byte[] { 1 });
            var queued = channel.sendData(QuicMessage.of(firstId, tail, true));
            channel.closeNow();
            for (var write : List.of(writeA, writeB, queued)) {
                assertThrows(ExecutionException.class, () -> write.get(3, TimeUnit.SECONDS));
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while ((!tail.isFree() || QuicWriteCreditTestSupport.activeMessageWriters(channel) != 0) && System.nanoTime() < deadline)
                Thread.sleep(2);
            assertTrue(tail.isFree());
            assertEquals(0, QuicWriteCreditTestSupport.activeMessageWriters(channel));
            return;
        }
        // For the priority comparison, keep the connection blocked when each stream reaches 17.
        boolean comparePriority = scenario == Scenario.PRIORITY;
        peer.send(new MaxDataFrame(comparePriority ? 34 : 128), lost -> {
        }, true);
        await(() -> first.cardinality() == 17 && second.cardinality() == 17 && blocked.containsAll(List.of(firstId, firstId + 4)));
        QuicWriteCreditTestSupport.awaitWriters(channel, 2);
        assertFalse(writeA.isDone());
        assertFalse(writeB.isDone());
        var high = new MaxStreamDataFrame(firstId + 4, 128);
        if (scenario == Scenario.BLOCK_HIGH) {
            peer.send(new MaxStreamDataFrame(firstId, 128), lost -> {
            }, true);
            await(() -> first.cardinality() == 32 && second.cardinality() == 17);
            peer.send(high, lost -> {
            }, true);
        } else {
            // Credit frames are processed in order. Release connection credit last so neither
            // writer can run before both stream grants have actually been applied.
            var shared = new MaxDataFrame(128);
            peer.send(new MaxStreamDataFrame(firstId, 128) {
                @Override
                public int getFrameLength() {
                    return super.getFrameLength() + high.getFrameLength() + (comparePriority ? shared.getFrameLength() : 0);
                }

                @Override
                public void serialize(ByteBuffer out) {
                    super.serialize(out);
                    high.serialize(out);
                    if (comparePriority)
                        shared.serialize(out);
                }
            }, lost -> {
            }, true);
        }
        await(() -> first.cardinality() == 32 && second.cardinality() == 32);
        writeA.get(3, TimeUnit.SECONDS);
        writeB.get(3, TimeUnit.SECONDS);
        QuicWriteCreditTestSupport.awaitWriters(channel, 0);
        channel.ping(2000).get(3, TimeUnit.SECONDS);
        synchronized (this) {
            if (scenario == Scenario.PRIORITY)
                assertEquals(firstId + 4, firstResumed);
            if (scenario == Scenario.LOSS)
                assertTrue(droppedConnection && droppedStream);
            verifyBlockedLimits();
        }
    }

    private synchronized boolean receive(QuicPacket packet) {
        if (!(packet instanceof ShortHeaderPacket))
            return false;
        var frames = packet.getFrames();
        if (scenario == Scenario.LOSS) {
            for (var frame : frames) {
                if (frame instanceof DataBlockedFrame && !droppedConnection) {
                    droppedConnection = true;
                    return true;
                }
                if (frame instanceof StreamDataBlockedFrame && !droppedStream) {
                    droppedStream = true;
                    return true;
                }
            }
        }
        assertTrue(packets.size() < 512, "unexpected number of packets during the two-stream exchange");
        packets.put(packet.getPacketNumber(), List.copyOf(frames));
        for (var frame : frames) {
            if (frame instanceof StreamFrame data) {
                boolean isFirst = data.getStreamId() == firstId;
                assertTrue(isFirst || data.getStreamId() == firstId + 4);
                for (byte value : data.getStreamData())
                    assertEquals(isFirst ? 'a' : 'b', value);
                int start = Math.toIntExact(data.getOffset());
                int end = start + data.getLength();
                assertTrue(end <= 32);
                if (end > 17 && firstResumed < 0)
                    firstResumed = data.getStreamId();
                (isFirst ? first : second).set(start, end);
            } else if (frame instanceof StreamDataBlockedFrame stream && stream.getStreamDataLimit() == 17) {
                blocked.add(stream.getStreamId());
            } else if (frame instanceof DataBlockedFrame connection && limit(connection) == 25) {
                blockedAt25++;
            }
        }
        notifyAll();
        return false;
    }

    private void verifyBlockedLimits() {
        int a = 0, b = 0;
        for (var frames : packets.values()) {
            for (var frame : frames) {
                if (frame instanceof DataBlockedFrame connection)
                    assertTrue(a + b <= limit(connection));
                if (frame instanceof StreamDataBlockedFrame stream)
                    assertTrue((stream.getStreamId() == firstId ? a : b) <= stream.getStreamDataLimit());
                if (frame instanceof StreamFrame stream) {
                    int end = Math.toIntExact(stream.getOffset() + stream.getLength());
                    if (stream.getStreamId() == firstId)
                        a = Math.max(a, end);
                    else
                        b = Math.max(b, end);
                }
            }
        }
        assertEquals(64, a + b);
    }

    private static long limit(DataBlockedFrame frame) {
        var bytes = ByteBuffer.allocate(frame.getFrameLength());
        frame.serialize(bytes);
        bytes.flip();
        bytes.get();
        try {
            return VariableLengthInteger.parseLong(bytes);
        } catch (tech.kwik.core.generic.InvalidIntegerEncodingException failure) {
            throw new AssertionError(failure);
        }
    }

    private synchronized void await(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (!done.getAsBoolean()) {
            long remaining = deadline - System.nanoTime();
            assertTrue(remaining > 0, "received " + first.cardinality() + "/" + second.cardinality() + ", DATA_BLOCKED count " + blockedAt25 + ", STREAM_DATA_BLOCKED " + blocked);
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
    }
}
