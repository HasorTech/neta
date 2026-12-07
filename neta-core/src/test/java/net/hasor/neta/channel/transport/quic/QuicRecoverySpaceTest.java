/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static net.hasor.neta.channel.transport.quic.QuicSentPacketTracker.*;
import static org.junit.jupiter.api.Assertions.*;

public class QuicRecoverySpaceTest {
    @Test
    public void samePacketNumbersAreIndependentAcrossSpaces() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        byte[] initial = { 1 }, handshake = { 2 }, app = { 3 };
        tracker.onPacketSent(INITIAL, 0, initial, 100, true, true);
        tracker.onPacketSent(HANDSHAKE, 0, handshake, 200, true, true);
        tracker.onPacketSent(APPLICATION, 0, app, 300, true, true);

        assertEquals(200, tracker.onAckReceived(HANDSHAKE, ack(0), -1).ackedBytes);
        assertEquals(400, tracker.getBytesInFlight());
        assertEquals(2, tracker.getUnackedCount());
        assertSame(initial, tracker.getProbePayload(INITIAL));
        assertNull(tracker.getProbePayload(HANDSHAKE));
        assertSame(app, tracker.getProbePayload(APPLICATION));
    }

    @Test
    public void acknowledgmentCannotValidateAnUnsentNumberInAnotherSpace() throws Exception {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(INITIAL, 5, new byte[] { 1 }, 100, true, true);

        assertThrows(QuicException.class, () -> tracker.onAckReceived(HANDSHAKE, ack(5), -1));
        assertEquals(100, tracker.getBytesInFlight());
    }

    @Test
    public void handshakeRttUpdatesOtherSpaceTimerWithoutSharingPacketLoss() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(INITIAL, 3, new byte[] { 1 }, 100, true, true);
        now.set(1010);
        tracker.onPacketSent(HANDSHAKE, 0, new byte[] { 2 }, 200, true, true);
        now.set(1100);

        assertTrue(tracker.onAckReceived(INITIAL, ack(3), -1).lostPayloads.isEmpty());
        assertEquals(100, tracker.getSmoothedRtt());
        assertEquals(210, tracker.getRecoveryDelay(HANDSHAKE));
        assertEquals(200, tracker.getBytesInFlight());
    }

    @Test
    public void armedLossTimerDisarmsOtherSpacePtoUntilLossIsHandled() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(HANDSHAKE, 0, null, 100, true, true);
        now.set(400);
        byte[] outstanding = { 1 };
        tracker.onPacketSent(INITIAL, 0, outstanding, 1200, true, true);
        tracker.onPacketSent(INITIAL, 1, null, 1200, true, true);

        now.set(500);
        assertTrue(tracker.onAckReceived(INITIAL, ack(1), -1).lostPayloads.isEmpty());
        assertEquals(13, tracker.getRecoveryDelay(INITIAL));
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(HANDSHAKE));
        assertFalse(tracker.isPtoExpired(HANDSHAKE));

        now.set(513);
        assertSame(outstanding, tracker.onLossTimeout(INITIAL).lostPayloads.get(0));
        assertEquals(0, tracker.getRecoveryDelay(HANDSHAKE));
        assertTrue(tracker.isPtoExpired(HANDSHAKE));
    }

    @Test
    public void alternatePathValidationDoesNotArmOrDelayActivePto() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        var alternate = new QuicSentPacketTracker.ProbeFlight();
        tracker.onPacketSent(APPLICATION, 0, null, 1200, true, true, alternate);
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(APPLICATION));
        assertEquals(10_800, tracker.sendAllowance(alternate));

        byte[] data = { 0x0a, 0, 1, 42 };
        tracker.onPacketSent(APPLICATION, 1, data, 80, true, true);
        long deadline = tracker.getRecoveryDelay(APPLICATION);
        assertTrue(deadline < Long.MAX_VALUE);
        now.set(deadline - 1);
        tracker.onPacketSent(APPLICATION, 2, null, 1200, true, true, alternate);
        assertEquals(1, tracker.getRecoveryDelay(APPLICATION));
        now.incrementAndGet();
        assertTrue(tracker.isPtoExpired(APPLICATION));
        assertSame(data, tracker.getProbePayload(APPLICATION));

        tracker.selectPath(false);
        assertTrue(tracker.isPtoExpired(APPLICATION), "the old path's reliable bytes remain eligible for retransmission");
        tracker.onAckReceived(APPLICATION, ack(1), -1, false);
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(APPLICATION));
    }

    @Test
    void pathValidationIncludesCurrentBackoffUntilAnAckResetsIt() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.confirmHandshake();
        tracker.setApplicationAckDelay(25);
        tracker.onPacketSent(0, null, 1200, true);
        now.set(200);
        tracker.onAckReceived(APPLICATION, ack(0), -1);
        assertEquals(1024, tracker.getPathValidationProbeTimeout());
        tracker.onPacketSent(1, null, 1200, true);
        tracker.onPtoSent();
        assertEquals(1250, tracker.getPathValidationProbeTimeout());
        tracker.onPtoSent();
        assertEquals(2500, tracker.getPathValidationProbeTimeout());
        now.set(400);
        tracker.onAckReceived(APPLICATION, ack(1), -1);
        assertEquals(1024, tracker.getPathValidationProbeTimeout());
    }

    @ParameterizedTest
    @CsvSource({ "10,1499", "600,2300" })
    public void validationPtoUsesLargerOfMeasuredAndInitialRtt(long measuredRtt, long expectedPto) throws Exception {
        AtomicLong now = new AtomicLong();
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.setApplicationAckDelay(500);
        tracker.onPacketSent(0, null, 1200, true);
        now.set(measuredRtt);
        tracker.onAckReceived(APPLICATION, ack(0), -1);
        assertEquals(expectedPto, tracker.getPathValidationProbeTimeout());
    }

    @ParameterizedTest
    @CsvSource({ "0,100,113", "1,8,9", "2,1,2" })
    public void lossDeadlineFiresWithoutAnotherAcknowledgment(int level, int rtt, int threshold) throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        byte[] first = { 1 };
        tracker.onPacketSent(level, 0, first, 100, true, true);
        tracker.onPacketSent(level, 1, new byte[] { 2 }, 100, true, true);
        now.set(1000 + rtt);
        assertTrue(tracker.onAckReceived(level, ack(1), -1).lostPayloads.isEmpty());
        assertEquals(threshold - rtt, tracker.getRecoveryDelay(level));
        now.set(1000 + threshold - 1);
        assertTrue(tracker.onLossTimeout(level).lostPayloads.isEmpty());
        now.incrementAndGet();
        assertSame(first, tracker.onLossTimeout(level).lostPayloads.get(0));
        assertEquals(0, tracker.getBytesInFlight());
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(level));
    }

    @Test
    public void amplificationCreditRearmsOnlyAffordableProbesAtTheirOriginalDeadline() {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(INITIAL, 0, new byte[] { 1 }, 1200, true, true);
        tracker.onPacketSent(HANDSHAKE, 0, new byte[] { 1 }, 50, true, true);
        tracker.allowHandshakeProbes(false, false);
        now.addAndGet(2000);
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(INITIAL));
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(HANDSHAKE));
        tracker.allowHandshakeProbes(false, true);
        assertFalse(tracker.isPtoExpired(INITIAL));
        assertTrue(tracker.isPtoExpired(HANDSHAKE));
        tracker.allowHandshakeProbes(true, true);
        assertTrue(tracker.isPtoExpired(INITIAL));
        assertEquals(1250, tracker.getBytesInFlight());
    }

    @Test
    public void discardingOneSpaceReleasesOnlyItsPendingBytes() {
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(() -> 1000L);
        tracker.onPacketSent(INITIAL, 0, new byte[] { 1 }, 1200, true, true);
        tracker.onPacketSent(HANDSHAKE, 0, new byte[] { 2 }, 300, true, true);
        tracker.onPacketSent(APPLICATION, 0, new byte[] { 3 }, 500, true, true);
        tracker.discardSpace(INITIAL);

        assertEquals(800, tracker.getBytesInFlight());
        assertEquals(2, tracker.getUnackedCount());
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(INITIAL));
        tracker.discardSpace(INITIAL);
        assertEquals(800, tracker.getBytesInFlight());
    }

    @Test
    public void paddedAckCountsInFlightButDoesNotArmPtoOrSampleRtt() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(INITIAL, 0, null, 1200, false, true);

        assertEquals(1200, tracker.getBytesInFlight());
        assertEquals(Long.MAX_VALUE, tracker.getRecoveryDelay(INITIAL));
        now.set(2000);

        assertEquals(1200, tracker.onAckReceived(INITIAL, ack(0), -1).ackedBytes);
        assertEquals(333, tracker.getSmoothedRtt());
        assertEquals(0, tracker.getBytesInFlight());
    }

    private static java.util.List<long[]> ack(long pn) {
        return Collections.singletonList(new long[] { pn, pn });
    }
}
