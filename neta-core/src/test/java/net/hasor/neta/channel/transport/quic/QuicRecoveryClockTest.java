/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicRecoveryClockTest {
    @Test
    void delayedAckProcessingUsesArrivalForRttAndCurrentTimeForLoss() throws Exception {
        for (int level : new int[] { QuicSentPacketTracker.INITIAL, QuicSentPacketTracker.HANDSHAKE, QuicSentPacketTracker.APPLICATION }) {
            AtomicLong now = new AtomicLong(100);
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
            byte[] lost = { QuicFrameType.PING };
            tracker.onPacketSent(level, 0, lost, 100, true, true);
            tracker.onPacketSent(level, 1, null, 100, true, true);
            now.set(300);
            QuicSentPacketTracker.AckResult result = tracker.onAckReceivedAt(level, ack(1), new QuicAckFrame(List.of(), 0, 0, 0, -1, 0), true, 0, 120);
            assertEquals(20, tracker.getSmoothedRtt());
            assertTrue(result.lostPayloads.contains(lost));
        }
    }

    @Test
    void handshakeProbeUsesEarliestDeadlineBeforeTheOtherEligibleSpace() {
        for (int first : new int[] { QuicSentPacketTracker.INITIAL, QuicSentPacketTracker.HANDSHAKE }) {
            int second = first == QuicSentPacketTracker.INITIAL ? QuicSentPacketTracker.HANDSHAKE : QuicSentPacketTracker.INITIAL;
            AtomicLong now = new AtomicLong();
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
            tracker.onPacketSent(first, 0, null, 100, true, true);
            now.set(100);
            tracker.onPacketSent(second, 0, null, 100, true, true);
            now.set(998);
            assertEquals(-1, tracker.expiredHandshakeProbeLevel());
            now.set(999);
            assertEquals(first, tracker.expiredHandshakeProbeLevel());
            assertTrue(tracker.canSendCompanionProbe(second));
            assertFalse(tracker.isPtoExpired(second));
            now.set(1100);
            assertEquals(first, tracker.expiredHandshakeProbeLevel());
            tracker.allowHandshakeProbes(first != QuicSentPacketTracker.INITIAL, first != QuicSentPacketTracker.HANDSHAKE);
            assertEquals(second, tracker.expiredHandshakeProbeLevel());
            assertFalse(tracker.canSendCompanionProbe(first));
        }
    }

    @Test
    void retryRestoresInitialFlightBudgetWithoutAcknowledgingIt() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(true, now::get);
        int initial = QuicSentPacketTracker.INITIAL;
        for (int pn = 0; pn < 10; pn++) {
            tracker.onPacketSent(initial, pn, null, 1200, true, true);
        }
        tracker.onPtoSent();
        tracker.resetRecoveryForRetry();
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(initial));
        assertEquals(999, tracker.getHandshakeProbeTimeout());
        assertEquals(0, tracker.pacingDelayNanos(12_000, null));
        assertFalse(tracker.peerCompletedAddressValidation());
        assertEquals(-1, tracker.onAckReceived(initial, ack(9), -1).largestNewlyAcked);
        tracker.onPacketSent(initial, 10, null, 1200, true, true);
        assertEquals(999, tracker.getRecoveryDelay(initial));
        now.set(25);
        assertEquals(1200, tracker.onAckReceived(initial, ack(10), -1).ackedBytes);
        assertEquals(25, tracker.getSmoothedRtt());
    }

    @Test
    void fractionalPtoIsRoundedAfterSharedBackoff() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.setApplicationAckDelay(25);
        for (int pn = 0; pn < 2; pn++) {
            tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, pn, null, 100, true, true);
            now.addAndGet(pn == 0 ? 1 : 8);
            tracker.onAckReceived(QuicSentPacketTracker.HANDSHAKE, ack(pn), -1);
        }
        // Base PTO is 10.375 ms. Only Application Data adds the peer's 25 ms delay.
        tracker.onPacketSent(2, null, 100, true);
        tracker.onPtoSent();
        assertEquals(21, tracker.getHandshakeProbeTimeout());
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(QuicSentPacketTracker.APPLICATION));
        tracker.confirmHandshake();
        assertEquals(71, tracker.getRecoveryDelay(QuicSentPacketTracker.APPLICATION));
        tracker.onPtoSent();
        assertEquals(42, tracker.getHandshakeProbeTimeout());
        assertEquals(142, tracker.getRecoveryDelay(QuicSentPacketTracker.APPLICATION));
        tracker.discardSpace(QuicSentPacketTracker.HANDSHAKE);
        assertEquals(36, tracker.getRecoveryDelay(QuicSentPacketTracker.APPLICATION));
    }

    @Test
    void repeatedShortSamplesRetainFractionalRttAndVariation() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        for (int pn = 0; pn <= 32; pn++) {
            tracker.onPacketSent(pn, null, 100, true);
            now.addAndGet(pn == 0 ? 1 : 8);
            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(pn), -1);
        }
        assertEquals(7, tracker.getSmoothedRtt());
        assertEquals(9, tracker.getBaseHandshakeProbeTimeout());
    }

    @Test
    public void applicationPtoUsedForClosingIncludesBackoffUntilAck() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.setApplicationAckDelay(25);
        assertEquals(1024, tracker.getBackedOffApplicationProbeTimeout());
        tracker.onPacketSent(0, null, 100, true);
        tracker.onPtoSent();
        tracker.onPtoSent();
        assertEquals(4096, tracker.getBackedOffApplicationProbeTimeout());
        assertEquals(1024, tracker.getApplicationProbeTimeout());
        now.set(10);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        assertEquals(55, tracker.getBackedOffApplicationProbeTimeout());
    }

    @Test
    public void onlyClientPreservesBackoffUntilAddressValidation() throws Exception {
        int initial = QuicSentPacketTracker.INITIAL;
        int handshake = QuicSentPacketTracker.HANDSHAKE;
        for (boolean client : new boolean[] { true, false }) {
            AtomicLong now = new AtomicLong();
            QuicSentPacketTracker tracker = new QuicSentPacketTracker(client, now::get);
            tracker.onPacketSent(initial, 0, null, 100, true, true);
            tracker.onPtoSent();
            now.set(40);
            tracker.onAckReceived(initial, ack(0), -1);
            assertEquals(!client, tracker.peerCompletedAddressValidation());
            assertEquals(client ? 240 : 120, tracker.getHandshakeProbeTimeout());
            tracker.onPacketSent(handshake, 0, null, 50, false, false);
            tracker.onPtoSent();
            tracker.onAckReceived(handshake, ack(0), -1);
            assertTrue(tracker.peerCompletedAddressValidation());
            assertEquals(120, tracker.getHandshakeProbeTimeout());
            tracker.onPtoSent();
            tracker.onAckReceived(handshake, ack(0), -1);
            assertEquals(240, tracker.getHandshakeProbeTimeout());
        }
    }

    @Test
    public void confirmationArmsOnlyOutstandingApplicationPacketsAtTheirOriginalDeadline() throws Exception {
        int app = QuicSentPacketTracker.APPLICATION;
        int handshake = QuicSentPacketTracker.HANDSHAKE;
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(handshake, 0, null, 100, true, true);
        tracker.onPacketSent(0, null, 100, true);
        assertEquals(999, tracker.getRecoveryDelay(handshake));
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(app));
        now.set(1500);
        assertTrue(tracker.isPtoExpired(handshake));
        assertFalse(tracker.isPtoExpired(app));
        tracker.discardSpace(handshake);
        assertFalse(tracker.isPtoExpired(app));
        assertEquals(100, tracker.getBytesInFlight());
        tracker.confirmHandshake();
        assertTrue(tracker.isPtoExpired(app));
        tracker.onAckReceived(app, ack(0), -1);
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(app));
    }

    @Test
    public void acknowledgedBeforeConfirmationDoesNotStartApplicationPto() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, null, 100, true);
        now.set(10);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        tracker.confirmHandshake();
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(QuicSentPacketTracker.APPLICATION));
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void ackOnlyDoesNotSampleRtt() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, null, 40, false);
        now.addAndGet(100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);

        assertEquals(333, tracker.getSmoothedRtt());
        assertEquals(166, tracker.getRttVar());
    }

    @Test
    public void duplicateAckDoesNotResetBackoffOrDeclareMoreLoss() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        tracker.onPacketSent(1, new byte[] { 2 }, 100, true);
        now.addAndGet(100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        tracker.onPtoSent();
        now.set(1400);

        assertTrue(tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1).lostPayloads.isEmpty());
        assertEquals(1, tracker.getUnackedCount());
        assertFalse(tracker.isPtoExpired());
        now.set(1600);
        assertTrue(tracker.isPtoExpired());
    }

    @Test
    public void remainingAckOnlyPacketDoesNotArmPto() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        tracker.onPacketSent(1, null, 40, false);
        now.addAndGet(100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        now.addAndGet(10000);
        assertFalse(tracker.isPtoExpired());
    }

    @Test
    public void ackRearmsFromLastElicitingSendNotAckArrival() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        now.set(1010);
        tracker.onPacketSent(1, new byte[] { 2 }, 100, true);
        now.set(1020);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        now.set(1069);
        assertFalse(tracker.isPtoExpired());
        now.set(1070);
        assertTrue(tracker.isPtoExpired());
    }

    @Test
    public void firstRttSampleIsNotIdentifiedByItsNumericValue() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        now.addAndGet(333);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(0), -1);
        tracker.onPacketSent(1, new byte[] { 2 }, 100, true);
        now.addAndGet(100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, ack(1), -1);

        assertEquals(303, tracker.getSmoothedRtt());
        assertEquals(183, tracker.getRttVar());
    }

    @Test
    public void repeatedPtoDoesNotOverflowIntoExpiredTimer() {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        for (int i = 0; i < 100; i++) {
            tracker.onPtoSent();
            assertFalse(tracker.isPtoExpired(), "backoff overflow at " + i);
        }
    }

    private static java.util.List<long[]> ack(long pn) {
        return Collections.singletonList(new long[] { pn, pn });
    }

    @Test
    public void negativeMonotonicClockAndZeroDeadlineRemainValid() {
        AtomicLong now = new AtomicLong(-999);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        now.set(-1);
        assertFalse(tracker.isPtoExpired());
        now.set(0);
        assertTrue(tracker.isPtoExpired());
    }

    @Test
    public void ptoDeadlineCrossesSignedClockBoundary() {
        AtomicLong now = new AtomicLong(Long.MAX_VALUE - 500);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        now.addAndGet(998);
        assertFalse(tracker.isPtoExpired());
        now.incrementAndGet();
        assertTrue(tracker.isPtoExpired());
    }
}
