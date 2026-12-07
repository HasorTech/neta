/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.AbstractList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QuicSentPacketTracker 单元测试 — RFC 9002 §5 RTT 估算 / §6 丢包检测 / §6.2 PTO。
 * <p>
 * 因 {@link QuicSentPacketTracker} 是包私有类，测试必须位于同包
 * {@code net.hasor.neta.channel.quic} 下。
 * <p>
 * 测试项（SP-1 ~ SP-10）：
 * <ul>
 *   <li>SP-1 : 初始状态（smoothedRtt=333, rttVar=166, bytesInFlight=0）</li>
 *   <li>SP-2 : ack-eliciting 包计入 bytesInFlight，确认后减去</li>
 *   <li>SP-3 : 非 ack-eliciting 包不计入 bytesInFlight</li>
 *   <li>SP-4 : unackedCount 随发送/确认正确增减</li>
 *   <li>SP-5 : 首次 RTT 样本初始化 smoothedRtt（replaces 333 estimate）</li>
 *   <li>SP-6 : minRtt 在首次 ACK 后被更新（不再是 MAX_VALUE）</li>
 *   <li>SP-7 : PACKET_THRESHOLD=3 丢包检测：gap≥3 则声明丢失</li>
 *   <li>SP-8 : gap＜PACKET_THRESHOLD 时不误报丢包</li>
 *   <li>SP-9 : 范围 ACK 正确移除多个包，bytesInFlight 归零</li>
 *   <li>SP-10: 所有包确认后 PTO 定时器重置，isPtoExpired() = false</li>
 * </ul>
 */
public class QuicSentPacketTrackerTest {

    @Test
    void rejectionClearsEarlyFlightAndPreservesApplicationPacketNumberGaps() throws Exception {
        var tracker = new QuicSentPacketTracker(() -> 1000L);
        int app = QuicSentPacketTracker.APPLICATION;
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { 1 }, 80, true, true);
        tracker.onApplicationPacketSent(0, new byte[] { 1 }, 100, true, true, null, false);
        tracker.onApplicationPacketSent(2, null, 120, true, true, null, false);
        assertEquals(300, tracker.getBytesInFlight());
        tracker.discardRejectedEarlyPackets();
        assertEquals(80, tracker.getBytesInFlight());
        tracker.onApplicationPacketSent(3, new byte[] { 1 }, 140, true, true, null, false);
        assertThrows(QuicException.class, () -> tracker.onAckReceived(app, List.of(new long[] { 1, 1 }), -1));
        tracker.onAckReceived(app, List.of(new long[] { 3, 3 }), -1);
        assertEquals(80, tracker.getBytesInFlight());
    }

    @Test
    void sparseWireAckLookupScalesWithRangeDepthRatherThanRangeCount() {
        AtomicInteger visits = new AtomicInteger();
        List<long[]> descending = new AbstractList<>() {
            @Override
            public long[] get(int index) {
                visits.incrementAndGet();
                long packetNumber = (4095L - index) * 2;
                return new long[] { packetNumber, packetNumber };
            }

            @Override
            public int size() {
                return 4096;
            }
        };
        for (int packetNumber = 0; packetNumber < 512; packetNumber++) {
            assertEquals((packetNumber & 1) == 0, QuicSentPacketTracker.isAcked(packetNumber, descending, true));
        }
        assertTrue(visits.get() < 7000, "PING ACK lookup scanned sparse ranges linearly");
    }

    @Test
    void pureAckPacketsDoNotAccumulateRecoveryHistory() throws Exception {
        for (int level : new int[] { QuicSentPacketTracker.INITIAL, QuicSentPacketTracker.HANDSHAKE, QuicSentPacketTracker.APPLICATION }) {
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
            for (long packetNumber = 0; packetNumber < 4096; packetNumber++) {
                tracker.onPacketSent(level, packetNumber, null, 48, false, false);
            }
            assertEquals(0, tracker.getUnackedCount(), "pure ACK packets need no loss or retransmission history");
            assertEquals(1024, tracker.getPureAckHistoryCount(level), "recent pure ACK history must be bounded");
            tracker.onAckReceived(level, List.of(new long[] { 4095, 4095 }), -1);
            assertEquals(1023, tracker.getPureAckHistoryCount(level));
            tracker.onPacketSent(level, 4096, new byte[] { 0x01 }, 100, true, true);
            assertEquals(1, tracker.getUnackedCount());
            tracker.onAckReceived(level, List.of(new long[] { 4096, 4096 }), -1);
            assertEquals(0, tracker.getUnackedCount());
            assertThrows(QuicException.class, () -> tracker.onAckReceived(level, List.of(new long[] { 4097, 4097 }), -1));
        }
    }

    @Test
    void recentPureAckCanTriggerLossOfOlderData() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        byte[] data = { 0x01 };
        tracker.onPacketSent(0, data, 100, true);
        for (int packetNumber = 1; packetNumber <= 3; packetNumber++) {
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, packetNumber, null, 48, false, false);
        }
        assertEquals(List.of(data), tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 3, 3 }), -1).lostPayloads);
        assertEquals(0, tracker.getUnackedCount());
    }

    @Test
    void cumulativeReportCanValidateTrialAcknowledgedOutOfOrder() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onApplicationPacketSent(0, null, 100, true, true, null, true);
        tracker.onPacketSent(1, null, 100, true);
        QuicAckFrame feedback = ecnFeedback(1, 0, 0);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 1, 1 }), feedback, true, 0);
        assertFalse(tracker.applicationEcn.mayMark());
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 0 }), feedback, true, 0);
        assertTrue(tracker.applicationEcn.mayMark());
    }

    @Test
    void mixedPathAckCannotValidateTwoMarkedPacketsWithOneCount() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onApplicationPacketSent(0, null, 100, true, true, null, true);
        tracker.selectPath(false);
        tracker.onApplicationPacketSent(1, null, 100, true, true, null, true);
        QuicAckFrame feedback = ecnFeedback(1, 0, 0);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 1 }), feedback, true, 0);
        assertFalse(tracker.applicationEcn.mayMark());
        assertEquals(12_000, tracker.getCongestionControl().getCwnd());
    }

    @Test
    void oldPathCeCannotHalveNewWindowWithSeparateOrCombinedAcknowledgments() throws Exception {
        for (boolean combined : new boolean[] { false, true }) {
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
            int app = QuicSentPacketTracker.APPLICATION;
            tracker.onApplicationPacketSent(0, null, 100, true, true, null, true);
            tracker.selectPath(false);
            QuicAckFrame ack = ecnFeedback(0, 0, 1);
            if (!combined) {
                tracker.onAckReceived(app, List.of(new long[] { 0, 0 }), ack, true, 0);
            }
            tracker.onApplicationPacketSent(1, null, 100, true, true, null, true);
            ack = ecnFeedback(1, 0, 1);
            tracker.onAckReceived(app, List.of(new long[] { combined ? 0 : 1, 1 }), ack, true, 0);
            assertTrue(tracker.applicationEcn.mayMark());
            assertEquals(12_000, tracker.getCongestionControl().getCwnd());
            tracker.onApplicationPacketSent(2, null, 100, true, true, null, true);
            ack = ecnFeedback(1, 0, 2);
            tracker.onAckReceived(app, List.of(new long[] { 2, 2 }), ack, true, 0);
            assertEquals(6000, tracker.getCongestionControl().getCwnd());
        }
    }

    @Test
    void reorderedFeedbackCannotDisableValidatedPathAndMigrationRequiresNewTrial() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        QuicAckFrame ack;
        tracker.onApplicationPacketSent(0, null, 100, true, true, null, true);
        assertFalse(tracker.applicationEcn.mayMark());
        ack = ecnFeedback(1, 0, 0);
        tracker.onAckReceived(2, List.of(new long[] { 0, 0 }), ack, true, 0);
        assertTrue(tracker.applicationEcn.mayMark());
        for (int pn = 1; pn <= 2; pn++) {
            tracker.onApplicationPacketSent(pn, null, 100, true, true, null, true);
        }
        ack = ecnFeedback(3, 0, 0);
        tracker.onAckReceived(2, List.of(new long[] { 2, 2 }), ack, true, 0);
        ack = ecnFeedback(3, 1, 0);
        tracker.onAckReceived(2, List.of(new long[] { 1, 1 }), ack, true, 0);
        assertTrue(tracker.applicationEcn.mayMark());
        tracker.onApplicationPacketSent(3, null, 100, true, true, null, true);
        tracker.onAckReceived(2, List.of(new long[] { 3, 3 }), ack, true, 0);
        assertFalse(tracker.applicationEcn.mayMark());
        tracker.selectPath(true);
        assertTrue(tracker.applicationEcn.mayMark());
        tracker.onApplicationPacketSent(4, null, 100, true, true, null, true);
        assertFalse(tracker.applicationEcn.mayMark());
        ack = ecnFeedback(5, 0, 0);
        tracker.onAckReceived(2, List.of(new long[] { 4, 4 }), ack, true, 0);
        assertTrue(tracker.applicationEcn.mayMark());
    }

    @Test
    void lostEcnTrialCannotEnableMarkingFromALateAcknowledgment() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onApplicationPacketSent(0, null, 100, true, true, null, true);
        tracker.onPacketSent(3, null, 100, true);
        QuicAckFrame ack = ecnFeedback(0, 0, -1);
        tracker.onAckReceived(2, List.of(new long[] { 3, 3 }), ack, true, 0);
        ack = ecnFeedback(1, 0, 0);
        tracker.onAckReceived(2, List.of(new long[] { 0, 0 }), ack, true, 0);
        assertFalse(tracker.applicationEcn.mayMark());
    }

    @Test
    void pacingRateUsesFractionalSmoothedRtt() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        for (int pn = 0; pn < 2; pn++) {
            tracker.onPacketSent(pn, null, 40, true);
            now.addAndGet(pn == 0 ? 1 : 5);
            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { pn, pn }), -1);
        }
        // Once the burst is full, quoting one extra packet isolates its refill time.
        Thread.sleep(10);
        assertEquals(0, tracker.pacingDelayNanos(12_000, null));
        assertEquals(120_000, tracker.pacingDelayNanos(13_200, null));
    }

    @Test
    public void blockedDatagramCreditsOnlyPacketsAlreadyInFlightOnItsPath() throws Exception {
        int app = QuicSentPacketTracker.APPLICATION;
        int window = (int) QuicCongestionControl.INITIAL_WINDOW;
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 10L);
        tracker.onPacketSent(0, null, window - 50, true);
        assertTrue(tracker.fitsSendWindow(50, null));
        assertFalse(tracker.fitsSendWindow(51, null));
        tracker.onPacketSent(1, null, 10, true);
        tracker.onAckReceived(app, List.of(new long[] { 0, 1 }), -1);
        assertEquals(2L * window - 50, tracker.getCongestionControl().getCwnd());
        tracker.onPacketSent(2, null, 40, true);
        assertFalse(tracker.fitsSendWindow(window + 1, new QuicSentPacketTracker.ProbeFlight()));
        tracker.onAckReceived(app, List.of(new long[] { 2, 2 }), -1);
        assertEquals(2L * window - 50, tracker.getCongestionControl().getCwnd());
    }

    @Test
    public void receiverDelayDoesNotReduceFirstSampleOrCrossMinimum() throws Exception {
        for (long delayUs : new long[] { 79_999, 80_000, 80_001, Long.MAX_VALUE }) {
            AtomicLong now = new AtomicLong();
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
            tracker.onPacketSent(0, null, 100, true);
            now.set(16);
            tracker.onAckReceived(2, List.of(new long[] { 0, 0 }), -1, true, 10_000);
            assertEquals(16, tracker.getSmoothedRtt());
            tracker.onPacketSent(1, null, 100, true);
            now.addAndGet(96);
            tracker.onAckReceived(2, List.of(new long[] { 1, 1 }), -1, true, delayUs);
            assertEquals(16, tracker.getMinRtt());
            assertEquals(delayUs <= 80_000 ? 16 : 26, tracker.getSmoothedRtt());
            assertEquals(delayUs <= 80_000 ? 6 : 26, tracker.getRttVar());
        }
    }

    @Test
    public void ackEcnConsumesAllCountersAndScalesDelayWithoutWrapping() {
        byte[] payload = { 5, 32, 1, 1, 0, 2, 3, 4, 5, 1 };
        QuicAckFrame ack = QuicAckFrames.decode(payload, 0, true);
        assertEquals(9, ack.getEnd());
        assertEquals(3, ack.getEct0Count());
        assertEquals(4, ack.getEct1Count());
        assertEquals(5, ack.getCeCount());
        assertArrayEquals(new long[] { 4, 5 }, ack.getRanges().get(0));
        assertArrayEquals(new long[] { 0, 2 }, ack.getRanges().get(1));
        assertEquals(32L << 20, ack.delayMicros(20));
        QuicAckFrame maxDelay = new QuicAckFrame(List.of(), (1L << 62) - 1, 0, 0, -1, 0);
        assertEquals(Long.MAX_VALUE, maxDelay.delayMicros(20));
        assertThrows(IllegalArgumentException.class, () -> QuicAckFrames.decode(new byte[] { 0, 0, 0, 1 }, 0, false));
        assertThrows(IllegalArgumentException.class, () -> QuicAckFrames.decode(new byte[] { 0, 0, 1, 0, 0, 0 }, 0, false));
        assertThrows(IllegalArgumentException.class, () -> QuicAckFrames.decode(new byte[] { 0, 0, 0, 0, 0, 0 }, 0, true));
    }

    @Test
    public void oldPathLossAndAckFinishDeliveryWithoutChangingNewWindow() throws Exception {
        AtomicLong now = new AtomicLong(0);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        byte[] lost = { 1 }, delivered = { 2 };
        tracker.onPacketSent(0, lost, 200, true);
        tracker.onPacketSent(1, delivered, 300, true);
        tracker.selectPath(false);
        assertEquals(0, tracker.getBytesInFlight());
        tracker.onPacketSent(2, null, 400, true);
        now.set(1000);
        var oldAck = tracker.onAckReceived(2, List.of(new long[] { 1, 1 }), 1);
        assertEquals(java.util.Set.of(delivered), oldAck.ackedPayloads);
        assertEquals(List.of(lost), oldAck.lostPayloads);
        assertEquals(333, tracker.getSmoothedRtt());
        assertEquals(400, tracker.getBytesInFlight());
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, tracker.getCongestionControl().getCwnd());
        tracker.onAckReceived(2, List.of(new long[] { 2, 2 }), 1);
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(1000, tracker.getSmoothedRtt());
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, tracker.getCongestionControl().getCwnd());
    }

    @Test
    public void retiredActiveFlightLeavesRoomForNewCandidateValidation() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 0L);
        int window = (int) QuicCongestionControl.INITIAL_WINDOW;
        tracker.onPacketSent(0, null, window, true);
        tracker.selectPath(false);
        var previous = new QuicSentPacketTracker.ProbeFlight();
        var candidate = new QuicSentPacketTracker.ProbeFlight();
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 1, null, window, true, true, previous);
        assertEquals(0, tracker.sendAllowance(previous));
        assertEquals(window, tracker.sendAllowance(candidate));
        assertTrue(tracker.pacingDelayNanos(1200, previous) > 0);
        assertEquals(0, tracker.pacingDelayNanos(1200, candidate));
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 2, null, 1200, true, true, candidate);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 2, 2 }), -1);
        assertEquals(0, tracker.sendAllowance(previous));
        assertEquals(window, tracker.sendAllowance(candidate));
    }

    @Test
    public void portChangeRetainsEstimatesAndAlternateProbeHasSeparateFlightAccounting() throws Exception {
        AtomicLong now = new AtomicLong(0);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, null, (int) QuicCongestionControl.INITIAL_WINDOW, true);
        now.set(17);
        tracker.onAckReceived(2, List.of(new long[] { 0, 0 }), -1);
        long window = tracker.getCongestionControl().getCwnd();
        tracker.selectPath(true);
        assertEquals(17, tracker.getSmoothedRtt());
        assertEquals(window, tracker.getCongestionControl().getCwnd());
        var alternate = new QuicSentPacketTracker.ProbeFlight();
        tracker.onPacketSent(2, 1, null, 1200, true, true, alternate);
        assertEquals(window, tracker.sendAllowance(null));
        assertEquals(QuicCongestionControl.INITIAL_WINDOW - 1200, tracker.sendAllowance(alternate));
        now.set(500);
        tracker.onAckReceived(2, List.of(new long[] { 1, 1 }), -1);
        assertEquals(17, tracker.getSmoothedRtt());
        assertEquals(window, tracker.getCongestionControl().getCwnd());
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, tracker.sendAllowance(alternate));
    }

    @Test
    public void newIpStartsWithFreshPacingCreditWithoutRefillingAgainOnValidation() {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 0L);
        int burst = (int) QuicCongestionControl.INITIAL_WINDOW;
        // Two bursts model exhausted credit plus debt from congestion-exempt probes.
        tracker.onPacketSent(0, null, 2 * burst, true);
        assertTrue(tracker.pacingDelayNanos(1200, null) > 0);

        tracker.selectPath(true);
        assertTrue(tracker.pacingDelayNanos(1200, null) > 0, "port-only rebinding retains pacing debt");
        tracker.selectPath(false);
        assertEquals(0, tracker.pacingDelayNanos(burst, null), "a different IP gets a fresh pacing bucket");

        tracker.onPacketSent(1, null, 2 * burst, true);
        tracker.resetPathEstimates();
        assertTrue(tracker.pacingDelayNanos(1200, null) > 0, "validating the current path must not grant another burst");
    }

    @Test
    public void mixedPathAcksCreditOnlyCurrentBytesAndRttNeedsCurrentReturnPath() throws Exception {
        int application = QuicSentPacketTracker.APPLICATION;
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, null, 500, true);
        tracker.selectPath(false);
        tracker.onPacketSent(1, null, 250, true);
        int outstanding = (int) QuicCongestionControl.INITIAL_WINDOW - 250;
        tracker.onPacketSent(2, null, outstanding, true);
        now.set(10);
        tracker.onAckReceived(application, List.of(new long[] { 0, 1 }), -1, false);
        assertEquals(QuicCongestionControl.INITIAL_WINDOW + 250, tracker.getCongestionControl().getCwnd());
        assertEquals(333, tracker.getSmoothedRtt());
        tracker.resetPathEstimates();
        assertEquals(outstanding, tracker.getBytesInFlight());
        tracker.onAckReceived(application, List.of(new long[] { 2, 2 }), -1);
        assertEquals(10, tracker.getSmoothedRtt());
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, tracker.getCongestionControl().getCwnd());
    }

    // ── SP-1: 初始状态 ────────────────────────────────────────────────────
    @Test
    public void testInitialValues() {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(false);
        assertEquals(333L, tracker.getSmoothedRtt(), "initial smoothedRtt should be 333 ms (RFC 9002 §6.2.2)");
        assertEquals(166L, tracker.getRttVar(), "initial rttVar should be 166 ms (RTTVAR = SRTT/2)");
        assertEquals(0L, tracker.getBytesInFlight(), "initial bytesInFlight should be 0");
        assertEquals(0, tracker.getUnackedCount(), "initial unackedCount should be 0");
        assertFalse(tracker.isPtoExpired(), "PTO timer must not be expired on empty tracker");
    }

    // ── SP-2: ack-eliciting 包计入 / 减少 bytesInFlight ────────────────────
    @Test
    public void testBytesInFlightAckEliciting() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0L, new byte[] { 0x01 }, 100, true);
        assertEquals(100L, tracker.getBytesInFlight(), "after send PN0(100 B): bytesInFlight=100");

        tracker.onPacketSent(1L, new byte[] { 0x02 }, 200, true);
        assertEquals(300L, tracker.getBytesInFlight(), "after send PN1(200 B): bytesInFlight=300");

        // Ack only PN0; gap for PN0: largestAcked=0, PN0==largestAcked → just removed, no loss
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 0L, 0L }), -1);
        assertEquals(200L, tracker.getBytesInFlight(), "after ack PN0: bytesInFlight=200");
    }

    // ── SP-3: 非 ack-eliciting 包不计入 bytesInFlight ─────────────────────
    @Test
    public void testBytesInFlightNonAckEliciting() {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(false);
        tracker.onPacketSent(0L, new byte[] { 0x00 }, 500, false);
        assertEquals(0L, tracker.getBytesInFlight(), "non-ack-eliciting send: bytesInFlight must stay 0");
    }

    // ── SP-4: unackedCount 随操作变化 ─────────────────────────────────────
    @Test
    public void testUnackedCountTracking() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0L, new byte[0], 50, true);
        tracker.onPacketSent(1L, new byte[0], 50, true);
        tracker.onPacketSent(2L, new byte[0], 50, true);
        assertEquals(3, tracker.getUnackedCount(), "3 sends: unackedCount=3");

        // Ack PN2 only; gap(2-0)=2 < 3 and gap(2-1)=1 < 3 → no packet-threshold loss
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 2L, 2L }), -1);
        assertEquals(2, tracker.getUnackedCount(), "PN2 acked, PN0/PN1 remain: unackedCount=2");
    }

    // ── SP-5: 首次 RTT 样本替换初始估算值 ──────────────────────────────────
    @Test
    public void testFirstRttSampleInitialization() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0L, new byte[0], 100, true);
        now.addAndGet(16);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 0L, 0L }), -1);

        long srtt = tracker.getSmoothedRtt();
        long rvar = tracker.getRttVar();
        // First sample: smoothedRtt = rttSample, rttVar = rttSample/2
        assertEquals(16, srtt);
        assertEquals(srtt / 2, rvar, "rttVar = smoothedRtt / 2 after first sample");
    }

    // ── SP-6: minRtt 在首次 ACK 后更新 ────────────────────────────────────
    @Test
    public void testMinRttTracking() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        // getMinRtt() returns smoothedRtt when no sample yet; after a sample it reflects real min
        long minBefore = tracker.getMinRtt();
        assertEquals(333L, minBefore, "minRtt fallback to smoothedRtt (333) before any sample");

        tracker.onPacketSent(0L, new byte[0], 100, true);
        now.addAndGet(10);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 0L, 0L }), -1);

        long minAfter = tracker.getMinRtt();
        assertEquals(10, minAfter);
    }

    // ── SP-7: PACKET_THRESHOLD=3 丢包声明 ─────────────────────────────────
    @Test
    public void testPacketThresholdLossDetection() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        byte[] payload0 = { 0x10, 0x20 };
        tracker.onPacketSent(0L, payload0, 100, true);
        tracker.onPacketSent(1L, new byte[] { 0x30 }, 100, true);
        tracker.onPacketSent(2L, new byte[] { 0x40 }, 100, true);
        tracker.onPacketSent(3L, new byte[] { 0x50 }, 100, true);

        // Ack PN3: largestAcked=3. Gap(3-0)=3 >= PACKET_THRESHOLD=3 → PN0 lost
        List<byte[]> lost = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 3L, 3L }), -1).lostPayloads;

        assertEquals(1, lost.size(), "gap==PACKET_THRESHOLD: exactly 1 packet declared lost");
        assertArrayEquals(payload0, lost.get(0), "declared lost payload should be PN0 content");
    }

    // ── SP-8: gap＜PACKET_THRESHOLD 时不误报 ──────────────────────────────
    @Test
    public void testNoFalseLossBeforeThreshold() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0L, new byte[] { 0x11 }, 100, true);
        tracker.onPacketSent(1L, new byte[] { 0x22 }, 100, true);
        tracker.onPacketSent(2L, new byte[] { 0x33 }, 100, true);

        // Ack PN2: gap(2-0)=2 < 3, gap(2-1)=1 < 3 → no packet-threshold loss
        List<byte[]> lost = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 2L, 2L }), -1).lostPayloads;

        assertEquals(0, lost.size(), "gap < PACKET_THRESHOLD: no loss declared");
        assertEquals(2, tracker.getUnackedCount(), "PN0/PN1 still unacked after PN2 ack");
    }

    // ── SP-9: 范围 ACK 确认多个包，bytesInFlight 归零 ─────────────────────
    @Test
    public void testRangeAckRemovesMultiplePackets() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        for (int i = 0; i < 5; i++) {
            tracker.onPacketSent(i, new byte[] { (byte) i }, 100, true);
        }

        assertEquals(5, tracker.getUnackedCount(), "5 sends: unackedCount=5");
        assertEquals(500L, tracker.getBytesInFlight(), "5 × 100 B: bytesInFlight=500");

        // Ack all 5 in one range [0,4]
        List<byte[]> lost = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 0L, 4L }), -1).lostPayloads;
        assertEquals(0, tracker.getUnackedCount(), "all acked in range: unackedCount=0");
        assertEquals(0L, tracker.getBytesInFlight(), "all acked: bytesInFlight=0");
        assertEquals(0, lost.size(), "no loss when full range acked");
    }

    // ── SP-10: 全部已确认后 PTO 定时器重置 ────────────────────────────────
    @Test
    public void testPtoResetAfterAllAcked() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(false);
        tracker.onPacketSent(0L, new byte[0], 100, true);
        // PTO timer is set (timer fires after 999ms with initial estimates; don't wait)
        assertFalse(tracker.isPtoExpired(), "PTO not expired immediately after send");

        // Ack PN0 → sentPackets empty → ptoExpiry reset to 0
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 0L, 0L }), -1);
        assertFalse(tracker.isPtoExpired(), "PTO timer reset to 0 when all packets acked");
    }

    private QuicAckFrame ecnFeedback(long ect0, long ect1, long ce) {
        return new QuicAckFrame(List.of(), 0, ect0, ect1, ce, 0);
    }
}
