/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.nio.channels.DatagramChannel;
import java.util.AbstractList;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicAckAccountingTest {
    @Test
    public void ackOfOriginalAndProbeReleasesSharedFrameOnce() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 10L);
        byte[] frame = { 1 };
        tracker.onPacketSent(0, frame, 70, true);
        tracker.onPacketSent(1, frame, 75, true);
        var result = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 1), -1);
        assertEquals(145, result.ackedBytes);
        assertEquals(Collections.singleton(frame), result.ackedPayloads);
    }

    @Test
    public void sparseAckMatchesSentHistoryWithoutRescanningEveryRange() throws Exception {
        int packets = 128;
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 10L);
        long[][] ranges = new long[packets / 2][2];
        for (int pn = 0; pn < packets; pn++) {
            tracker.onPacketSent(pn, null, 100, true);
            if ((pn & 1) == 1) {
                Arrays.fill(ranges[(packets - 1 - pn) / 2], pn);
            }
        }
        class CountingRanges extends AbstractList<long[]> {
            int reads;

            @Override
            public long[] get(int index) {
                reads++;
                return ranges[index];
            }

            @Override
            public int size() {
                return ranges.length;
            }
        }
        CountingRanges sparse = new CountingRanges();
        assertEquals(6400, tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, sparse, -1).ackedBytes);
        assertTrue(sparse.reads <= ranges.length + 7 * packets, "ACK range reads: " + sparse.reads);
    }

    @Test
    public void lateAckOfPacketSentDuringRecoveryCannotGrowWindowAfterRecoveryEnds() throws Exception {
        AtomicLong now = new AtomicLong();
        int app = QuicSentPacketTracker.APPLICATION;
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        QuicCongestionControl cc = tracker.getCongestionControl();
        tracker.onPacketSent(0, null, 1200, true);
        tracker.onPacketSent(3, null, 1200, true);
        now.set(10);
        tracker.onAckReceived(app, ack(3, 3), -1);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());
        assertEquals(6000, cc.getCwnd());

        tracker.onAckReceived(app, ack(0, 0), -1);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());

        tracker.onPacketSent(4, null, 1200, true);
        tracker.pacingLimitedWithDemand(6000);
        tracker.onPacketSent(7, null, 28, false);
        tracker.onAckReceived(app, ack(7, 7), -1);
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());

        assertEquals(0, tracker.onAckReceived(app, ack(4, 4), -1).ackedBytes);
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
        assertEquals(6000, cc.getCwnd());
    }

    @Test
    public void pacedDemandMustFillRemainingWindowForAckToGrowIt() throws Exception {
        for (long offered : new long[] { 10_799, 10_800 }) {
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 0L);
            tracker.onPacketSent(0, null, 1200, true);
            tracker.pacingLimitedWithDemand(offered);
            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 0), -1);
            assertEquals(offered == 10_800 ? 13_200 : 12_000, tracker.getCongestionControl().getCwnd());
        }
    }

    @Test
    public void oneLossBatchCanSpanMoreThanTheRetainedPacketHistory() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        int app = QuicSentPacketTracker.APPLICATION;
        tracker.setApplicationAckDelay(25);
        tracker.onPacketSent(0, null, 40, true);
        now.set(10);
        tracker.onAckReceived(app, ack(0, 0), -1);
        now.set(100);
        tracker.onPacketSent(1, null, 40, true);
        now.set(200);
        for (int pn = 2; pn <= 1030; pn++) {
            tracker.onPacketSent(pn, null, 40, true);
        }
        now.set(251);
        tracker.onPacketSent(1031, null, 40, true);
        now.set(300);
        tracker.onPacketSent(1032, null, 40, true);
        now.set(310);
        tracker.onAckReceived(app, ack(1032, 1032), -1);
        assertEquals(2400, tracker.getCongestionControl().getCwnd());
    }

    @Test
    public void lossInSeparateSpacesCombinesUnlessAnInterveningLossIsLaterAcknowledged() throws Exception {
        for (boolean lateAck : new boolean[] { false, true }) {
            AtomicLong now = new AtomicLong();
            int app = QuicSentPacketTracker.APPLICATION;
            int hs = QuicSentPacketTracker.HANDSHAKE;
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
            tracker.setApplicationAckDelay(25);
            tracker.onPacketSent(0, null, 80, true);
            now.set(10);
            tracker.onAckReceived(app, ack(0, 0), -1);
            now.set(100);
            tracker.onPacketSent(1, null, 80, true);
            now.set(180);
            tracker.onPacketSent(2, null, 80, true);
            now.set(300);
            tracker.onPacketSent(hs, 0, null, 80, true, true);
            now.set(400);
            tracker.onPacketSent(3, null, 80, true);
            tracker.onPacketSent(hs, 1, null, 80, true, true);
            now.set(410);
            tracker.onAckReceived(app, ack(3, 3), -1);
            assertEquals(6000, tracker.getCongestionControl().getCwnd());
            if (lateAck) {
                tracker.onAckReceived(app, ack(2, 2), -1);
            }
            now.set(420);
            tracker.onAckReceived(hs, ack(1, 1), -1);
            assertEquals(lateAck ? 6000 : 2400, tracker.getCongestionControl().getCwnd());
            assertEquals(lateAck ? 10 : 20, tracker.getMinRtt());
        }
    }

    @Test
    public void persistentLossRequiresPriorRttAndStrictlyExceedsDurationWithoutInterveningAck() throws Exception {
        for (String scenario : Arrays.asList("exceeds", "equal", "cross-space-ack", "no-prior-rtt", "ack-only-endpoint", "unacknowledged-middle")) {
            AtomicLong now = new AtomicLong();
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
            tracker.setApplicationAckDelay(25);
            int app = QuicSentPacketTracker.APPLICATION;
            tracker.onPacketSent(0, null, 80, true);
            if (!scenario.equals("no-prior-rtt")) {
                now.set(10);
                tracker.onAckReceived(app, ack(0, 0), -1);
            }
            now.set(100);
            tracker.onPacketSent(1, null, 80, !scenario.equals("ack-only-endpoint"));
            if (scenario.equals("cross-space-ack") || scenario.equals("unacknowledged-middle")) {
                now.set(120);
                tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, null, 40, false, false);
                if (scenario.equals("cross-space-ack")) {
                    tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(0, 0), -1);
                }
            }
            now.set(scenario.equals("equal") ? 250 : 251);
            tracker.onPacketSent(2, null, 80, true);
            now.set(300);
            tracker.onPacketSent(3, null, 80, true);
            tracker.onPtoSent();
            now.set(310);
            tracker.onAckReceived(app, ack(3, 3), -1);
            long window = tracker.getCongestionControl().getCwnd();
            assertEquals(scenario.equals("exceeds") || scenario.equals("unacknowledged-middle") ? 2400 : 6000, window, "scenario " + scenario);
        }
    }

    @Test
    public void persistentCongestionReplacesTheOldMinimumWithTheLatestRtt() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        int app = QuicSentPacketTracker.APPLICATION;
        tracker.setApplicationAckDelay(25);
        tracker.onPacketSent(0, null, 80, true);
        now.set(10);
        tracker.onAckReceived(app, ack(0, 0), -1);
        assertEquals(10, tracker.getMinRtt());

        now.set(100);
        tracker.onPacketSent(1, null, 80, true);
        now.set(500);
        tracker.onPacketSent(2, null, 80, true);
        now.set(600);
        tracker.onPacketSent(3, null, 80, true);
        now.set(640);
        tracker.onAckReceived(app, ack(3, 3), -1);
        assertEquals(2400, tracker.getCongestionControl().getCwnd());
        assertEquals(40, tracker.getMinRtt());

        now.set(700);
        tracker.onPacketSent(4, null, 80, true);
        now.set(715);
        tracker.onAckReceived(app, ack(4, 4), -1);
        assertEquals(15, tracker.getMinRtt());
    }

    @Test
    public void packetNumberWidthUsesOnlyAcknowledgmentsInItsOwnSpace() throws Exception {
        for (int space = 0; space < 3; space++) {
            final int level = space;
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
            assertEquals(1, tracker.encodedPacketNumberLength(level, 255));
            assertEquals(2, tracker.encodedPacketNumberLength(level, 256));
            assertEquals(4, tracker.encodedPacketNumberLength(level, 0xffffffffL));
            assertThrows(IllegalStateException.class, () -> tracker.encodedPacketNumberLength(level, 1L << 32));
            tracker.onPacketSent(level, 1, null, 40, true, true);
            tracker.onAckReceived(level, ack(1, 1), -1);
            assertEquals(1, tracker.encodedPacketNumberLength((level + 1) % 3, 200));
            for (int width = 1; width <= 4; width++) {
                long halfRange = 1L << (8 * width - 1);
                assertEquals(width, tracker.encodedPacketNumberLength(level, halfRange));
                if (width < 4) {
                    assertEquals(width + 1, tracker.encodedPacketNumberLength(level, halfRange + 1));
                } else {
                    assertThrows(IllegalStateException.class, () -> tracker.encodedPacketNumberLength(level, halfRange + 1));
                }
            }

            long maximum = (1L << 62) - 1;
            tracker.onPacketSent(level, maximum - 1, null, 40, true, true);
            tracker.onAckReceived(level, ack(maximum - 1, maximum - 1), -1);
            assertEquals(1, tracker.encodedPacketNumberLength(level, maximum));
            assertThrows(IllegalStateException.class, () -> tracker.encodedPacketNumberLength(level, maximum + 1));
        }
    }

    @Test
    public void boundedSkippedRangesRemainIndependentOfLossAndRetry() throws Exception {
        int level = QuicSentPacketTracker.INITIAL;
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        for (int pn = 1; pn <= 129; pn += 2) {
            tracker.onPacketSent(level, pn, null, 30, true, true);
        }
        tracker.onAckReceived(level, ack(129, 129), -1);
        tracker.resetRecoveryForRetry();
        assertEquals(-1, tracker.onAckReceived(level, ack(0, 0), -1).largestNewlyAcked);
        assertThrows(QuicException.class, () -> tracker.onAckReceived(level, ack(2, 2), -1));
        tracker.onPacketSent(level, 1000000, null, 30, true, true);
        tracker.onPacketSent(level, 500000, null, 30, true, true);
        assertEquals(30, tracker.onAckReceived(level, ack(500000, 500000), -1).ackedBytes);
        assertThrows(QuicException.class, () -> tracker.onAckReceived(level, ack(499999, 499999), -1));
        assertThrows(QuicException.class, () -> tracker.onAckReceived(level, ack(500001, 500001), -1));
        tracker.discardSpace(level);
        assertEquals(-1, tracker.onAckReceived(level, ack(500001, 500001), -1).largestNewlyAcked);
    }

    @Test
    public void ackRangesCannotCoverKnownUnsentNumbers() throws Exception {
        for (int level = 0; level < 3; level++) {
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
            tracker.onPacketSent(level, 0, null, 45, true, true);
            tracker.onPacketSent(level, 5, null, 52, true, true);
            final int space = level;
            QuicException invalid = assertThrows(QuicException.class, () -> tracker.onAckReceived(space, Arrays.asList(new long[] { 5, 5 }, new long[] { 0, 3 }), -1));
            assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, invalid.getErrorCode());
            assertEquals(97, tracker.getBytesInFlight());
            assertEquals(97, tracker.onAckReceived(space, Arrays.asList(new long[] { 5, 5 }, new long[] { 0, 0 }), -1).ackedBytes);
        }
    }

    @Test
    public void lateAckHistoryIsBoundedAndDiscardedWithItsSpace() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        int level = QuicSentPacketTracker.HANDSHAKE;
        for (int pn = 0; pn < 1025; pn++) {
            tracker.onPacketSent(level, pn, null, 40, true, true);
        }
        tracker.onPacketSent(level, 1027, null, 40, true, true);
        tracker.onAckReceived(level, ack(1027, 1027), -1);
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(-1, tracker.onAckReceived(level, ack(0, 0), -1).largestNewlyAcked);
        assertEquals(1, tracker.onAckReceived(level, ack(1, 1), -1).largestNewlyAcked);
        tracker.discardSpace(level);
        assertEquals(-1, tracker.onAckReceived(level, ack(1024, 1024), -1).largestNewlyAcked);
    }

    @Test
    public void lateAckRetiresRetransmittedDataOnce() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        byte[] frame = { 7 };
        tracker.onPacketSent(0, frame, 80, true);
        tracker.onPacketSent(3, null, 40, true);
        int level = QuicSentPacketTracker.APPLICATION;
        assertEquals(Collections.singletonList(frame), tracker.onAckReceived(level, ack(3, 3), -1).lostPayloads);
        tracker.onPacketSent(4, frame, 85, true);
        long window = tracker.getCongestionControl().getCwnd();
        QuicSentPacketTracker.AckResult late = tracker.onAckReceived(level, ack(0, 0), -1);
        assertEquals(Collections.singleton(frame), late.ackedPayloads);
        assertEquals(0, late.ackedBytes);
        assertEquals(85, tracker.getBytesInFlight());
        assertEquals(window, tracker.getCongestionControl().getCwnd());
        assertEquals(-1, tracker.onAckReceived(level, ack(0, 0), -1).largestNewlyAcked);
        tracker.onPacketSent(7, null, 40, true);
        assertTrue(tracker.onAckReceived(level, ack(7, 7), -1).lostPayloads.isEmpty());
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void inFlightProbeCopyKeepsPtoArmedAfterOriginalFrameIsAcknowledged() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        int app = QuicSentPacketTracker.APPLICATION;
        byte[] stream = { 0x0a, 0, 1, 42 };
        tracker.onPacketSent(0, stream, 80, true);
        now.set(tracker.getRecoveryDelay(app));
        assertTrue(tracker.isPtoExpired());
        assertSame(stream, tracker.getProbePayload(app));
        tracker.onPacketSent(1, stream, 80, true);
        tracker.onPtoSent();

        tracker.onAckReceived(app, ack(0, 0), -1);
        assertEquals(80, tracker.getBytesInFlight());
        assertNull(tracker.getProbePayload(app));
        long remaining = tracker.getRecoveryDelay(app);
        assertTrue(remaining > 0 && remaining < Long.MAX_VALUE);
        now.addAndGet(remaining - 1);
        assertFalse(tracker.isPtoExpired());
        now.incrementAndGet();
        assertTrue(tracker.isPtoExpired());
    }

    @Test
    public void accountsOnlyNewlyAckedActualBytes() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0, null, 40, false);
        tracker.onPacketSent(1, new byte[] { 1 }, 81, true);
        tracker.onPacketSent(2, new byte[] { 1 }, 117, true);
        QuicSentPacketTracker.AckResult first = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 1), -1);
        assertEquals(81, first.ackedBytes);
        QuicSentPacketTracker.AckResult second = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 2), -1);
        assertEquals(117, second.ackedBytes);
        QuicSentPacketTracker.AckResult duplicate = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 2), -1);
        assertEquals(0, duplicate.ackedBytes);
        assertEquals(-1, duplicate.largestNewlyAcked);
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void unsentAcknowledgmentDoesNotMutateRecovery() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0, new byte[] { 1 }, 123, true);
        try {
            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 100), -1);
            fail("unsent packet accepted");
        } catch (QuicException e) {
            assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, e.getErrorCode());
        }

        assertEquals(123, tracker.getBytesInFlight());
        assertEquals(1, tracker.getUnackedCount());
        assertEquals(333, tracker.getSmoothedRtt());
        assertEquals(123, tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 0), -1).ackedBytes);
    }

    @Test
    public void malformedRangeDoesNotPartiallyApplyEarlierRanges() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(0, new byte[] { 1 }, 123, true);
        for (long[] invalid : new long[][] { { -1, 0 }, { 1, 0 }, { 0 }, {} }) {
            try {
                tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Arrays.asList(new long[] { 0, 0 }, invalid), -1);
                fail("invalid range accepted");
            } catch (QuicException e) {
                assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, e.getErrorCode());
            }
            assertEquals(123, tracker.getBytesInFlight());
            assertEquals(1, tracker.getUnackedCount());
        }
    }

    @Test
    public void lowerReorderedAckStillProvidesANewRttSample() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        tracker.onPacketSent(1, new byte[] { 1 }, 100, true);
        now.set(1100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(1, 1), -1);
        assertEquals(100, tracker.getSmoothedRtt());
        now.set(1110);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 0), -1);

        assertEquals(101, tracker.getSmoothedRtt());
        assertEquals(40, tracker.getRttVar());
    }

    @Test
    public void largestAckOnlyPacketCanSampleWhenSameAckConfirmsData() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        now.set(1050);
        tracker.onPacketSent(1, null, 40, false);
        now.set(1100);

        assertEquals(100, tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 1), -1).ackedBytes);
        assertEquals(50, tracker.getSmoothedRtt());
    }

    @Test
    public void dispatchedDuplicateAckDoesNotGrowCongestionWindow() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel udp = DatagramChannel.open()) {
            QuicSoConfig config = new QuicSoConfig();
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, udp, null, false);
            // Record before channel promotion, as HANDSHAKE_DONE is sent on the server.
            handshake.getSentPacketTracker().onPacketSent(0, new byte[] { 1 }, 87, true);
            QuicChannelAsync channel = new QuicChannelAsync(new QuicInitConfigData(), udp, config, context, null, null, handshake);
            assertSame(handshake.getSentPacketTracker(), channel.getSentPacketTracker());
            long initial = channel.getCongestionControl().getCwnd();
            handshake.getSentPacketTracker().onPacketSent(1, null, (int) initial - 87, true);
            byte[] ack = QuicControlFrames.buildAckFrame(0, 0);
            channel.dispatchReceivedFrames(0, ack);
            assertEquals(initial + 87, channel.getCongestionControl().getCwnd());
            for (int i = 0; i < 100; i++)
                channel.dispatchReceivedFrames(i + 1, ack);
            assertEquals(initial + 87, channel.getCongestionControl().getCwnd());
        } finally {
            context.shutdown();
        }
    }

    private static java.util.List<long[]> ack(long start, long end) {
        return Collections.singletonList(new long[] { start, end });
    }

    @Test
    public void handshakeCongestionWindowSurvivesPromotion() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 0, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, null, (int) QuicCongestionControl.INITIAL_WINDOW - 1200, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.INITIAL, ack(0, 0), -1);
            assertEquals(QuicCongestionControl.INITIAL_WINDOW + 1200, fixture.controller().getCwnd());
        }
    }

    @Test
    public void oldHigherPacketNumberInOtherSpaceDoesNotEndRecovery() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 1000, new byte[] { 1 }, 900, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 0, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 3, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.INITIAL, ack(3, 3), -1);
            QuicCongestionControl cc = fixture.controller();
            assertEquals(QuicCongestionControl.INITIAL_WINDOW / 2, cc.getCwnd());
            fixture.tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(1000, 1000), -1);

            assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());
            assertEquals(QuicCongestionControl.INITIAL_WINDOW / 2, cc.getCwnd());
            fixture.tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { 1 }, 1000, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(0, 0), -1);

            assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
            assertEquals(QuicCongestionControl.INITIAL_WINDOW / 2, cc.getCwnd());
        }
    }

    @Test
    public void acknowledgingAnAckOnlyPacketEndsOnlyItsOwnRecoveryPeriod() throws Exception {
        int app = QuicSentPacketTracker.APPLICATION;
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        QuicCongestionControl cc = tracker.getCongestionControl();
        tracker.onPacketSent(app, 0, null, 1200, true, true);
        tracker.onPacketSent(app, 1, null, 40, false, false);
        tracker.onPacketSent(app, 3, null, 1200, true, true);
        tracker.onAckReceived(app, ack(3, 3), -1);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());
        tracker.onAckReceived(app, ack(1, 1), -1);
        assertEquals(QuicCongestionControl.State.RECOVERY, cc.getState());
        long reduced = cc.getCwnd();
        tracker.onPacketSent(app, 4, null, 40, false, false);
        assertEquals(0, tracker.onAckReceived(app, ack(4, 4), -1).ackedBytes);
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(reduced, cc.getCwnd());
        assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
    }

    @Test
    public void mixedAckOnlyGrowsForBytesSentAfterRecoveryStarted() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, new byte[] { 1 }, 900, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 0, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 3, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.INITIAL, ack(3, 3), -1);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 1, new byte[] { 1 }, 1000, true, true);
            int remaining = (int) fixture.tracker.sendAllowance(null);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 2, null, remaining, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 1), -1);
            long reduced = QuicCongestionControl.INITIAL_WINDOW / 2;
            assertEquals(reduced + QuicCongestionControl.MAX_DATAGRAM_SIZE * 1000 / reduced, fixture.controller().getCwnd());
        }
    }

    @Test
    public void delayedOldLossCannotReduceWindowAfterRecoveryEnded() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 0, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { 1 }, 1000, true, true);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 3, new byte[] { 1 }, 1000, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(3, 3), -1);
            fixture.tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, new byte[] { 1 }, 1000, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 0), -1);
            QuicCongestionControl cc = fixture.controller();
            assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
            long before = cc.getCwnd();
            fixture.tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 3, new byte[] { 1 }, 1200, true, true);
            fixture.tracker.onAckReceived(QuicSentPacketTracker.INITIAL, ack(3, 3), -1);

            assertTrue(cc.getCwnd() >= before, "old loss must not halve the new window");
            assertEquals(QuicCongestionControl.State.CONGESTION_AVOIDANCE, cc.getState());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService          context   = WriteRetryTestHelper.createContextService();
        final DatagramChannel           udp       = DatagramChannel.open();
        final QuicSoConfig              config    = new QuicSoConfig();
        final QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, udp, null, false);
        final QuicSentPacketTracker     tracker   = handshake.getSentPacketTracker();
        QuicChannelAsync channel;

        private Fixture() throws Exception {
        }

        private QuicCongestionControl controller() {
            if (channel == null) {
                channel = new QuicChannelAsync(new QuicInitConfigData(), udp, config, context, null, null, handshake);
            }
            return channel.getCongestionControl();
        }

        public void close() throws Exception {
            handshake.stopRecovery();
            try {
                udp.close();
            } finally {
                context.shutdown();
            }
        }
    }

    @Test
    public void unmarkedPacketsIgnoreEcnFeedbackAcrossPacketNumberSpaces() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        QuicCongestionControl cc = tracker.getCongestionControl();
        tracker.onPacketSent(QuicSentPacketTracker.INITIAL, 0, new byte[] { 1 }, 1200, true, true);
        tracker.onAckReceived(QuicSentPacketTracker.INITIAL, ack(0, 0), 1);
        assertEquals(QuicCongestionControl.INITIAL_WINDOW, cc.getCwnd());
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, new byte[] { 1 }, 1000, true, true);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0, 0), 0);
        long before = cc.getCwnd();
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState());
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { 1 }, 1000, true, true);
        tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(0, 0), 1);

        assertEquals(before, cc.getCwnd());
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState());
    }

    @Test
    public void repeatedInvalidEcnFeedbackAndDiscardDoNotReduceWindow() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        QuicCongestionControl cc = tracker.getCongestionControl();
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { 1 }, 1000, true, true);
        tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(0, 0), 1);
        long reduced = cc.getCwnd();
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 1, new byte[] { 1 }, 1000, true, true);
        tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(0, 1), 1);
        assertEquals(reduced, cc.getCwnd());
        long before = cc.getCwnd();
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 2, new byte[] { 1 }, 1000, true, true);
        tracker.discardSpace(QuicSentPacketTracker.HANDSHAKE);

        assertEquals(before, cc.getCwnd());
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(QuicCongestionControl.State.SLOW_START, cc.getState());
    }
}
