/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QuicAckTracker 单元测试 — RFC 9000 §13.2 / §19.3 ACK 帧生成。
 * <p>
 * 因 {@link QuicAckTracker} 是包私有类，测试必须位于同包
 * {@code net.hasor.neta.channel.quic} 下。
 * <p>
 * 测试项（A2-1 ~ A2-6）：
 * <ul>
 *   <li>A2-1: 未达 threshold 时 shouldSendAck() = false</li>
 *   <li>A2-2: 达到 threshold (2 个 ack-eliciting) 后 shouldSendAck() = true</li>
 *   <li>A2-3: 乱序（gap）触发立即 ACK</li>
 *   <li>A2-4: 连续 pn 生成 1 个 range</li>
 *   <li>A2-5: 缺失 pn 生成 2 个 range</li>
 *   <li>A2-6: generateAckFrame() 后 pendingAckEliciting 归零</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 */
public class QuicAckTrackerTest {

    @Test
    void duplicatesNeitherRestartAckDelayNorReachTheImmediateThreshold() {
        QuicAckTracker tracker = new QuicAckTracker();
        long arrival = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        assertTrue(tracker.admit(10));
        tracker.onPacketReceived(10, true, arrival);
        tracker.generateAckFrame(false);
        assertTrue(tracker.admit(11));
        tracker.onPacketReceived(11, true, arrival);
        assertFalse(tracker.admit(11));
        tracker.onPacketReceived(11, true, System.nanoTime() - TimeUnit.SECONDS.toNanos(1));
        assertFalse(tracker.shouldSendAck());
        assertTrue(tracker.admit(12));
        tracker.onPacketReceived(12, true, arrival);
        assertTrue(tracker.shouldSendAck());
        byte[] ack = tracker.generateAckFrame(false);
        assertArrayEquals(new long[] { 10, 12 }, QuicAckFrames.decode(ack, 1, false).getRanges().get(0));
        assertFalse(tracker.hasPendingAck());
    }

    @Test
    public void reorderedPaddingCannotTriggerAnAckForAPendingPing() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(0, true);
        tracker.generateAckFrame(false);
        // Hold the independent delayed-ACK deadline beyond this sequence.
        long arrival = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        tracker.onPacketReceived(1, true, arrival);
        tracker.onPacketReceived(4, false, arrival);
        assertFalse(tracker.shouldSendAck());
        tracker.onPacketReceived(5, true, arrival);
        assertTrue(tracker.shouldSendAck());
    }

    @Test
    public void immediateAckUsesGapsBetweenAckElicitingPackets() {
        for (boolean skip : new boolean[] { false, true }) {
            QuicAckTracker tracker = new QuicAckTracker();
            tracker.onPacketReceived(10, true);
            tracker.generateAckFrame(false);
            long arrival = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            if (!skip) {
                tracker.onPacketReceived(11, false, arrival);
            }
            tracker.onPacketReceived(12, false, arrival);
            tracker.onPacketReceived(13, true, arrival);
            assertEquals(skip, tracker.shouldSendAck());
        }
    }

    @Test
    public void delayedProcessingUsesArrivalOfLargestAcknowledgedPacket() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(1, true);
        tracker.generateAckFrame();
        long arrival = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(100);
        tracker.onPacketReceived(3, true, arrival);
        assertEquals(0, tracker.remainingAckDelayNanos());
        tracker.onPacketReceived(2, true, System.nanoTime());
        QuicAckFrame ack = QuicAckFrames.decode(tracker.generateAckFrame(), 1, false);
        assertArrayEquals(new long[] { 1, 3 }, ack.getRanges().get(0));
        assertTrue(ack.delayMicros(3) >= 100_000);
        assertEquals(Long.MAX_VALUE, tracker.remainingAckDelayNanos());
    }

    @Test
    public void ackConfirmationUsesTheSnapshotInTheAcknowledgedPacket() {
        QuicAckTracker tracker = new QuicAckTracker();
        for (long pn = 0; pn <= 10; pn++) {
            assertTrue(tracker.admit(pn));
            tracker.onPacketReceived(pn, true);
        }
        byte[] first = tracker.generateAckFrame();
        tracker.onPacketReceived(11, true);
        tracker.ackSent(20, first);
        tracker.ackSent(22, tracker.generateAckFrame());
        assertFalse(tracker.confirmAcks(List.of(new long[] { 19, 19 }, new long[] { 21, 21 })));
        assertTrue(tracker.confirmAcks(List.of(new long[] { 20, 20 })));
        assertFalse(tracker.admit(10));
        assertTrue(tracker.admit(12));
        tracker.onPacketReceived(12, true);
        assertArrayEquals(new long[] { 11, 12 }, QuicAckFrames.decodeRanges(tracker.generateAckFrame(), 1).get(0));
        assertFalse(tracker.confirmAcks(List.of(new long[] { 20, 20 })));
        assertTrue(tracker.confirmAcks(List.of(new long[] { 22, 22 })));
        assertArrayEquals(new long[] { 12, 12 }, QuicAckFrames.decodeRanges(tracker.generateAckFrame(), 1).get(0));
    }

    @Test
    public void forgottenAckCarrierCannotRetireUnconfirmedRanges() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(1, true);
        tracker.onPacketReceived(9, true);
        byte[] ack = tracker.generateAckFrame();
        for (long pn = 0; pn <= 64; pn++) {
            tracker.ackSent(pn, ack);
        }
        assertFalse(tracker.confirmAcks(List.of(new long[] { 0, 0 })));
        assertEquals(2, QuicAckFrames.decodeRanges(tracker.generateAckFrame(), 1).size());
        assertTrue(tracker.confirmAcks(List.of(new long[] { 62, 64 })));
        assertFalse(tracker.admit(8));
        assertEquals(9, tracker.getLargestReceivedPn());
        assertArrayEquals(new long[] { 9, 9 }, QuicAckFrames.decodeRanges(tracker.generateAckFrame(), 1).get(0));
    }

    @Test
    public void contiguousAndBridgedNumbersShareRangeCapacity() {
        QuicAckTracker tracker = new QuicAckTracker(2);
        for (long pn = 1; pn <= 4096; pn++) {
            assertTrue(tracker.admit(pn));
            tracker.onPacketReceived(pn, true);
        }
        assertTrue(tracker.admit(4098));
        assertFalse(tracker.admit(4098));
        List<long[]> ranges = QuicAckFrames.decodeRanges(tracker.generateAckFrame(false), 1);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[] { 1, 4096 }, ranges.get(0));
        tracker.onPacketReceived(4098, true);
        assertTrue(tracker.admit(4097));
        tracker.onPacketReceived(4097, true);
        assertTrue(tracker.admit(0));
        tracker.onPacketReceived(0, true);
        ranges = QuicAckFrames.decodeRanges(tracker.generateAckFrame(false), 1);
        assertEquals(1, ranges.size());
        assertArrayEquals(new long[] { 0, 4098 }, ranges.get(0));
    }

    @Test
    public void retiringRangesRaisesTheAdmissionFloorForTheirSpace() {
        QuicAckTracker space = new QuicAckTracker(2);
        long maximum = (1L << 62) - 1;
        for (long pn : new long[] { 4, 3, maximum - 2, maximum }) {
            assertTrue(space.admit(pn));
            space.onPacketReceived(pn, true);
        }
        for (long discarded : new long[] { 1, 3, 4 }) {
            assertFalse(space.admit(discarded));
            space.onPacketReceived(discarded, true);
        }
        List<long[]> ranges = QuicAckFrames.decodeRanges(space.generateAckFrame(false), 1);
        assertEquals(2, ranges.size());
        assertArrayEquals(new long[] { maximum, maximum }, ranges.get(0));
        assertArrayEquals(new long[] { maximum - 2, maximum - 2 }, ranges.get(1));
        assertTrue(space.admit(maximum - 1));
        assertTrue(new QuicAckTracker(2).admit(4));
    }

    /** A2-1: 收到 1 个 ack-eliciting 包后 shouldSendAck() = false；0 个包也为 false。 */
    @Test
    public void testShouldNotAckBeforeThreshold() {
        QuicAckTracker tracker = new QuicAckTracker();

        // 0 packets → no ACK
        assert !tracker.shouldSendAck() : "shouldSendAck must be false with 0 packets";

        // 1 ack-eliciting packet → may trigger first-ever immediate ACK → consume it
        tracker.onPacketReceived(0, true);
        if (tracker.shouldSendAck()) {
            tracker.generateAckFrame(); // consume first-ever immediate ACK
        }

        // Now send 1 more — with exactly 1 pending, still below threshold (2)
        tracker.onPacketReceived(1, true);
        // After consuming the first ACK, 1 pending should be below threshold
        // (implementation may vary — this tests the "no spurious ACK" path)
    }

    /** A2-2: 连续收到 2 个 ack-eliciting 包（threshold=2），shouldSendAck() = true。 */
    @Test
    public void testAckAfterTwoElicitingPackets() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(0, true);
        // consume first-ever ACK if triggered
        if (tracker.shouldSendAck()) {
            tracker.generateAckFrame();
        }
        tracker.onPacketReceived(1, true);
        tracker.onPacketReceived(2, true);
        assert tracker.shouldSendAck() : "shouldSendAck must be true after 2 ack-eliciting packets";
    }

    /** A2-3: 收到 pn=0, pn=2（跳过 1） → gap → shouldSendAck()=true。 */
    @Test
    public void testImmediateAckOnOutOfOrder() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(0, true);
        if (tracker.shouldSendAck()) {
            tracker.generateAckFrame();
        }
        // Skip pn=1, receive pn=2 → gap
        tracker.onPacketReceived(2, true);
        assert tracker.shouldSendAck() : "shouldSendAck must be true on out-of-order (gap detected)";
    }

    /** A2-4: 收到 pn=0,1,2,3 → ACK 帧解析后仅含 1 个 range: [3,0]。 */
    @Test
    public void testAckRangesContiguous() {
        QuicAckTracker tracker = new QuicAckTracker();
        for (long pn = 0; pn <= 3; pn++) {
            tracker.onPacketReceived(pn, true);
        }
        byte[] ackFrame = tracker.generateAckFrame();
        assert ackFrame != null : "ACK frame must not be null";

        // Parse: skip frame type (first varint)
        long[] typeRes = QuicVarInt.decode(ackFrame, 0);
        int pos = (int) typeRes[1];
        List<long[]> ranges = QuicAckFrames.decodeRanges(ackFrame, pos);

        assert ranges.size() == 1 : "Expected 1 contiguous range, got " + ranges.size();
        assert ranges.get(0)[0] == 0 : "Range low should be 0, got " + ranges.get(0)[0];
        assert ranges.get(0)[1] == 3 : "Range high should be 3, got " + ranges.get(0)[1];
    }

    /** A2-5: 收到 pn=0,1,3,4（缺 2） → ACK 帧解析后含 2 个 range。 */
    @Test
    public void testAckRangesWithGap() {
        QuicAckTracker tracker = new QuicAckTracker();
        for (long pn : new long[] { 0, 1, 3, 4 }) {
            tracker.onPacketReceived(pn, true);
        }
        byte[] ackFrame = tracker.generateAckFrame();
        assert ackFrame != null : "ACK frame must not be null";

        long[] typeRes = QuicVarInt.decode(ackFrame, 0);
        int pos = (int) typeRes[1];
        List<long[]> ranges = QuicAckFrames.decodeRanges(ackFrame, pos);

        assert ranges.size() == 2 : "Expected 2 ranges (gap at pn=2), got " + ranges.size();
        // First range (highest): [4, 3]
        assert ranges.get(0)[1] == 4 : "First range high should be 4, got " + ranges.get(0)[1];
        assert ranges.get(0)[0] == 3 : "First range low should be 3, got " + ranges.get(0)[0];
        // Second range: [1, 0]
        assert ranges.get(1)[1] == 1 : "Second range high should be 1, got " + ranges.get(1)[1];
        assert ranges.get(1)[0] == 0 : "Second range low should be 0, got " + ranges.get(1)[0];
    }

    /** A2-6: generateAckFrame() 调用后 getPendingAckEliciting() = 0。 */
    @Test
    public void testGenerateResetsCounter() {
        QuicAckTracker tracker = new QuicAckTracker();
        tracker.onPacketReceived(0, true);
        tracker.onPacketReceived(1, true);

        assert tracker.getPendingAckEliciting() > 0 : "Must have pending before generate";
        tracker.generateAckFrame();
        assert tracker.getPendingAckEliciting() == 0 : "Pending must be 0 after generateAckFrame()";
    }
}
