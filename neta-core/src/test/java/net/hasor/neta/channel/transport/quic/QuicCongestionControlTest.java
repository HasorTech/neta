/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * QuicCongestionControl 单元测试 — RFC 9002 §7 NewReno 拥塞控制。
 * <p>
 * 因 {@link QuicCongestionControl} 是包私有类，测试必须位于同包
 * {@code net.hasor.neta.channel.quic} 下。
 * <p>
 * 测试项（CC-1 ~ CC-12）：
 * <ul>
 *   <li>CC-1 : INITIAL_WINDOW = 12000 B（≈10 × 1200 MTU），初始状态 SLOW_START</li>
 *   <li>CC-2 : 慢启动阶段 cwnd += ackedBytes（RFC 9002 §7.3.1）</li>
 *   <li>CC-3 : cwnd ≥ ssthresh 时进入拥塞避免（CONGESTION_AVOIDANCE）</li>
 *   <li>CC-4 : 拥塞避免阶段 cwnd += MAX_DATAGRAM_SIZE * ackedBytes / cwnd（加法增加）</li>
 *   <li>CC-5 : 丢包进入 RECOVERY，ssthresh = cwnd/2</li>
 *   <li>CC-6 : MINIMUM_WINDOW = 2 × 1200 = 2400 B，cwnd 不低于此值</li>
 *   <li>CC-7 : 已处于 RECOVERY 时再次丢包不重复削减 cwnd</li>
 *   <li>CC-8 : 恢复开始之后发送的数据包被确认时退出 RECOVERY → CONGESTION_AVOIDANCE</li>
 *   <li>CC-9 : 持续拥塞：cwnd 重置为 MINIMUM_WINDOW，回到 SLOW_START</li>
 *   <li>CC-10: reset() 恢复全部初始状态</li>
 *   <li>CC-11: canSend(bytesInFlight) 正确门控（< cwnd 允许，>= cwnd 拒绝）</li>
 *   <li>ECN 计数由发送记录器按包号空间管理。</li>
 * </ul>
 */
public class QuicCongestionControlTest {

    // ── CC-1: 初始窗口与初始状态 ───────────────────────────────────────────
    @Test
    public void testInitialWindowAndState() {
        QuicCongestionControl cc = new QuicCongestionControl();
        assertEquals(12000L, QuicCongestionControl.INITIAL_WINDOW, "INITIAL_WINDOW constant must be 12000 B");
        assertEquals(2400L, QuicCongestionControl.MINIMUM_WINDOW, "MINIMUM_WINDOW constant must be 2400 B");
        assertEquals(1200L, QuicCongestionControl.MAX_DATAGRAM_SIZE, "MAX_DATAGRAM_SIZE constant must be 1200 B");
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, cc.getCwnd(), "initial cwnd = INITIAL_WINDOW");
        assertEquals(Long.MAX_VALUE, cc.getSsthresh(), "initial ssthresh = Long.MAX_VALUE");
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState(), "initial state = SLOW_START");
    }

    @Test
    void validatedPathSizeControlsInitialWindowLossFloorAndAdditiveGrowth() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.updateMaxDatagramSize(1452);
        cc.reset();
        assertEquals(14_520, cc.getCwnd());
        cc.onCongestionEvent(0, 0);
        cc.onPacketsAcked(7260, 1, true);
        assertEquals(7260 + 1452, cc.getCwnd());
        cc.onPersistentCongestion();
        assertEquals(2904, cc.getCwnd());
        cc.updateMaxDatagramSize(1200);
        cc.reset();
        assertEquals(12_000, cc.getCwnd());
        cc.onPersistentCongestion();
        cc.updateMaxDatagramSize(1452);
        assertEquals(2400, cc.getCwnd());
        cc.onCongestionEvent(1, 1);
        assertEquals(2400, cc.getCwnd(), "an MTU change and a loss cannot grow a live byte window");
    }

    // ── CC-2: 慢启动阶段 cwnd 线性增长 ─────────────────────────────────────
    @Test
    public void testSlowStartCwndGrowth() {
        QuicCongestionControl cc = new QuicCongestionControl();
        long cwndBefore = cc.getCwnd();   // 12000
        cc.onPacketsAcked(1000L, 0L, true);

        assertEquals(cwndBefore + 1000L, cc.getCwnd(), "slow start: cwnd += ackedBytes (1000)");
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState(), "still in SLOW_START (cwnd < MAX_VALUE)");
    }

    // ── CC-3: cwnd ≥ ssthresh 触发进入拥塞避免 ────────────────────────────
    @Test
    public void testSlowStartToAvoidanceTransition() {
        QuicCongestionControl cc = new QuicCongestionControl();
        // First set ssthresh via a loss event (cwnd=12000 → ssthresh=6000, enter RECOVERY)
        cc.onCongestionEvent(0L, 0L);
        // A packet sent after the congestion event ends recovery.
        cc.onPacketsAcked(1L, 1L, true);
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState(), "exit RECOVERY → CONGESTION_AVOIDANCE");
        // ssthresh should be 6000 now; any further ack should keep CA
        long cwndCA = cc.getCwnd();
        cc.onPacketsAcked(100L, 2L, true);
        // In CA: cwnd += 1200 * 100 / cwnd
        long expectedIncrease = QuicCongestionControl.MAX_DATAGRAM_SIZE * 100L / cwndCA;
        assertEquals(cwndCA + expectedIncrease, cc.getCwnd(), "CA: additive increase applied");
    }

    @Test
    public void smallWindowLimitedAcksEarnFractionalCreditAcrossPackets() {
        QuicCongestionControl cc = new QuicCongestionControl();
        for (int i = 0; i < 190; i++) {
            cc.onPacketsAcked(1200, i, true);
        }
        cc.onCongestionEvent(189, 189);
        assertEquals(120000, cc.getCwnd());
        cc.onPacketsAcked(40, 190, true);
        cc.onPacketsAcked(40, 191, false);
        cc.onPacketsAcked(40, 189, true);
        cc.onPacketsAcked(40, 192, true);
        assertEquals(120000, cc.getCwnd());
        cc.onPacketsAcked(40, 193, true);
        assertEquals(120001, cc.getCwnd());
        for (int i = 3; i < 3000; i++) {
            cc.onPacketsAcked(40, 191 + i, true);
        }
        long growth = cc.getCwnd() - 120000;
        assertTrue(growth >= 1188 && growth <= 1200, "growth " + growth);
    }

    @Test
    public void freshCongestionEpochStartsWithoutCreditFromThePreviousWindow() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onCongestionEvent(0, 0);
        cc.onPacketsAcked(4, 1, true);
        assertEquals(6000, cc.getCwnd());
        cc.onCongestionEvent(1, 1);
        cc.onPacketsAcked(1, 2, true);
        assertEquals(3000, cc.getCwnd());
        cc.onPacketsAcked(1, 3, true);
        cc.reset();
        cc.onCongestionEvent(0, 0);
        cc.onPacketsAcked(4, 1, true);
        assertEquals(6000, cc.getCwnd());
    }

    // ── CC-4: 拥塞避免阶段加法增加公式 ────────────────────────────────────
    @Test
    public void testCongestionAvoidanceFormula() {
        QuicCongestionControl cc = new QuicCongestionControl();
        // Enter RECOVERY via loss (cwnd=12000 → ssthresh=6000, cwnd=6000)
        cc.onCongestionEvent(0L, 0L);
        assertEquals(6000L, cc.getCwnd(), "after loss: cwnd = ssthresh = max(12000/2, 2400) = 6000");
        // Send order 1 is after the recovery boundary.
        cc.onPacketsAcked(1L, 1L, true);

        assertEquals(6000L, cc.getCwnd(), "exit recovery: cwnd unchanged at 6000");
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState(), "state = CONGESTION_AVOIDANCE");

        // CA formula: cwnd += MAX_DATAGRAM_SIZE * ackedBytes / cwnd
        // ackedBytes=1000: increase = 1200 * 1000 / 6000 = 200
        long increase = QuicCongestionControl.MAX_DATAGRAM_SIZE * 1000L / 6000L;
        assertEquals(200L, increase, "1200 * 1000 / 6000 = 200");
        cc.onPacketsAcked(1000L, 2L, true);
        assertEquals(6000L + 200L, cc.getCwnd(), "CA cwnd = 6000 + 200 = 6200");
    }

    // ── CC-5: 丢包进入 RECOVERY，ssthresh / cwnd 正确削减 ─────────────────
    @Test
    public void testLossEntersRecovery() {
        QuicCongestionControl cc = new QuicCongestionControl();
        long beforeCwnd = cc.getCwnd();   // 12000
        cc.onCongestionEvent(5L, 5L);

        long expectedSsthresh = beforeCwnd / 2;
        assertEquals(expectedSsthresh, cc.getSsthresh(), "ssthresh = cwnd/2");
        assertEquals(expectedSsthresh, cc.getCwnd(), "cwnd = ssthresh after loss");
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState(), "state = RECOVERY after loss");
    }

    // ── CC-6: MINIMUM_WINDOW 下限保护 ─────────────────────────────────────
    @Test
    public void testMinimumWindowEnforced() {
        QuicCongestionControl cc = new QuicCongestionControl();
        // Repeatedly halve cwnd until minimum kicks in
        // Cycle 1: cwnd=12000 → loss → cwnd=6000
        cc.onCongestionEvent(0L, 0L);
        cc.onPacketsAcked(1L, 1L, true); // exit recovery
        // Cycle 2: cwnd=6000 → loss → cwnd=3000
        cc.onCongestionEvent(2L, 2L);
        cc.onPacketsAcked(1L, 3L, true); // exit recovery
        // Cycle 3: cwnd=3000 → loss → max(1500, 2400)=2400
        cc.onCongestionEvent(4L, 4L);

        assertEquals(QuicCongestionControl.MINIMUM_WINDOW, cc.getCwnd(), "cwnd must not go below MINIMUM_WINDOW (2400)");
        assertEquals(1500, cc.getSsthresh(), "loss halves the threshold even at the window floor");
        cc.onPersistentCongestion();
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
        cc.onPacketsAcked(1200, 5, true);
        assertEquals(3000, cc.getCwnd(), "the first ACK above the threshold uses additive increase");
    }

    // ── CC-7: 已在 RECOVERY 时再丢包不重复削减 ────────────────────────────
    @Test
    public void testNoDoubleReductionInRecovery() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onCongestionEvent(0L, 1L);
        long cwndAfterFirstLoss = cc.getCwnd();      // 6000
        long ssthreshAfterFirstLoss = cc.getSsthresh(); // 6000

        // Second loss while already in RECOVERY must be ignored
        cc.onCongestionEvent(1L, 1L);

        assertEquals(cwndAfterFirstLoss, cc.getCwnd(), "cwnd unchanged during RECOVERY");
        assertEquals(ssthreshAfterFirstLoss, cc.getSsthresh(), "ssthresh unchanged during RECOVERY");
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState(), "still in RECOVERY");
    }

    // ── CC-8: 恢复开始之后的发送被确认 ────────────────────────────────────
    @Test
    public void testRecoveryExit() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onCongestionEvent(5L, 10L);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState(), "enters RECOVERY");

        // Packet sent before recovery: do not exit or grow.
        cc.onPacketsAcked(100L, 10L, true);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());

        // Packet sent after recovery starts: exit and grow.
        long before = cc.getCwnd();
        cc.onPacketsAcked(100L, 11L, true);

        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
        assertEquals(before + QuicCongestionControl.MAX_DATAGRAM_SIZE * 100 / before, cc.getCwnd());
    }

    @Test
    void persistentCongestionAtThresholdUsesAdditiveIncrease() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.updateMaxDatagramSize(3000);
        cc.onCongestionEvent(0, 0);
        cc.onPersistentCongestion();
        assertEquals(6000, cc.getCwnd());
        assertEquals(cc.getCwnd(), cc.getSsthresh());
        cc.onPacketsAcked(1000, 1, true);
        assertEquals(6500, cc.getCwnd());
    }

    // ── CC-9: 持续拥塞重置 cwnd 到 MINIMUM_WINDOW ─────────────────────────
    @Test
    public void testPersistentCongestion() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onCongestionEvent(0L, 0L); // enter RECOVERY first
        cc.onPersistentCongestion();

        assertEquals(QuicCongestionControl.MINIMUM_WINDOW, cc.getCwnd(), "persistent congestion: cwnd = MINIMUM_WINDOW");
        assertEquals(QuicCongestionControl.INITIAL_WINDOW / 2, cc.getSsthresh());
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState(), "persistent congestion: reset to SLOW_START");
        cc.onPacketsAcked(1200, 1, true);
        assertEquals(3600, cc.getCwnd());
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState());
    }

    // ── CC-10: reset() 恢复全部初始状态 ────────────────────────────────────
    @Test
    public void testReset() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onPacketsAcked(5000L, 0L, true);
        cc.onCongestionEvent(1L, 1L);
        // Now state is dirty; reset it
        cc.reset();

        assertEquals(QuicCongestionControl.INITIAL_WINDOW, cc.getCwnd(), "reset: cwnd = INITIAL_WINDOW");
        assertEquals(Long.MAX_VALUE, cc.getSsthresh(), "reset: ssthresh = Long.MAX_VALUE");
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState(), "reset: state = SLOW_START");
        assertTrue(cc.canSend(0L), "reset: canSend(0) must be true");
    }

    // ── CC-11: canSend() 正确门控发送 ─────────────────────────────────────
    @Test
    public void testCanSend() {
        QuicCongestionControl cc = new QuicCongestionControl();
        long cwnd = cc.getCwnd(); // 12000

        assertTrue(cc.canSend(0L), "canSend(0): bytesInFlight=0 < cwnd → allowed");
        assertTrue(cc.canSend(cwnd - 1), "canSend(cwnd-1): just below limit → allowed");
        assertFalse(cc.canSend(cwnd), "canSend(cwnd): bytesInFlight == cwnd → blocked");
        assertFalse(cc.canSend(cwnd + 1), "canSend(cwnd+1): exceeds cwnd → blocked");
    }

    @Test
    public void oldLossAndAckDoNotChangeWindowAfterRecoveryExit() {
        QuicCongestionControl cc = new QuicCongestionControl();
        cc.onCongestionEvent(0, 10);
        cc.onPacketsAcked(1000, 11, true);
        long before = cc.getCwnd();
        cc.onCongestionEvent(9, 11);
        cc.onPacketsAcked(1000, 10, true);

        assertEquals(before, cc.getCwnd());
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
        cc.onCongestionEvent(11, 11);
        assertEquals(Math.max(before / 2, QuicCongestionControl.MINIMUM_WINDOW), cc.getCwnd());
    }
}
