/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicPmtuTrackerTest {
    @Test
    public void lostPmtuProbeDoesNotSignalCongestion() throws Exception {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        long generation = tracker.onPmtuProbeSent(0, 1400);
        for (int pn = 1; pn <= 3; pn++) {
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, pn, null, 100, true, true);
        }
        QuicSentPacketTracker.AckResult result = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 3, 3 }), -1);
        assertEquals(12000, tracker.getCongestionControl().getCwnd(), "loss of an oversized PMTU probe is not evidence of congestion");
        assertEquals(200, tracker.getBytesInFlight());
        assertEquals(1, result.pmtuEvents.size());
        assertEvent(result.pmtuEvents.get(0), 0, 1400, generation, false, false);
        assertTrue(result.lostPayloads.isEmpty());

        result = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 0 }), -1);
        assertEquals(1, result.pmtuEvents.size());
        assertEvent(result.pmtuEvents.get(0), 0, 1400, generation, true, true);
        assertEquals(200, tracker.getBytesInFlight());
        assertTrue(tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 0 }), -1).pmtuEvents.isEmpty());
    }

    @Test
    public void pmtuLossTimeoutReportsProbeWithoutCongestion() throws Exception {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        long generation = tracker.onPmtuProbeSent(0, 1400);
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 1, null, 100, true, true);
        clock.set(110);
        assertTrue(tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 1, 1 }), -1).pmtuEvents.isEmpty());
        clock.set(113);
        QuicSentPacketTracker.AckResult result = tracker.onLossTimeout(QuicSentPacketTracker.APPLICATION);
        assertEquals(1, result.pmtuEvents.size());
        assertEvent(result.pmtuEvents.get(0), 0, 1400, generation, false, false);
        assertEquals(12000, tracker.getCongestionControl().getCwnd());
        assertEquals(0, tracker.getBytesInFlight());
        assertTrue(tracker.onLossTimeout(QuicSentPacketTracker.APPLICATION).pmtuEvents.isEmpty());
    }

    @Test
    public void pmtuProbeAcknowledgmentRetainsSendingPathGeneration() throws Exception {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        long oldGeneration = tracker.onPmtuProbeSent(0, 1400);
        tracker.selectPath(false);
        long newGeneration = tracker.onPmtuProbeSent(1, 1450);
        assertNotEquals(oldGeneration, newGeneration);
        clock.incrementAndGet();
        QuicSentPacketTracker.AckResult oldAck = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 0 }), -1);
        assertEquals(1, oldAck.pmtuEvents.size());
        assertEvent(oldAck.pmtuEvents.get(0), 0, 1400, oldGeneration, true, false);
        assertEquals(1450, tracker.getBytesInFlight());
        QuicSentPacketTracker.AckResult newAck = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 1, 1 }), -1);
        assertEquals(1, newAck.pmtuEvents.size());
        assertEvent(newAck.pmtuEvents.get(0), 1, 1450, newGeneration, true, false);
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void normalLossStillSignalsCongestionAlongsidePmtuLoss() throws Exception {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, new byte[] { QuicFrameType.PING }, 100, true, true);
        long generation = tracker.onPmtuProbeSent(1, 1400);
        for (int pn = 2; pn <= 4; pn++) {
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, pn, null, 100, true, true);
        }
        QuicSentPacketTracker.AckResult result = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 4, 4 }), -1);
        assertEquals(6000, tracker.getCongestionControl().getCwnd());
        assertEquals(1, result.pmtuEvents.size());
        assertEvent(result.pmtuEvents.get(0), 1, 1400, generation, false, false);
        assertEquals(1, result.lostPayloads.size());
    }

    @Test
    public void spacedPmtuLossesNeverEstablishPersistentCongestion() throws Exception {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, 100, true, true);
        clock.set(110);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 0, 0 }), -1);
        clock.set(120);
        tracker.onPmtuProbeSent(1, 1400);
        clock.set(220);
        tracker.onPmtuProbeSent(2, 1400);
        clock.set(320);
        tracker.onPmtuProbeSent(3, 1400);
        clock.set(350);
        tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 4, null, 100, true, true);
        clock.set(351);
        QuicSentPacketTracker.AckResult result = tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, List.of(new long[] { 4, 4 }), -1);
        assertEquals(3, result.pmtuEvents.size());
        assertEquals(12000, tracker.getCongestionControl().getCwnd());
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void pmtuProbeArmsPtoButIsNotSelectedForRetransmission() {
        AtomicLong clock = new AtomicLong(100);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.confirmHandshake();
        tracker.onPmtuProbeSent(0, 1400);
        assertEquals(1400, tracker.getBytesInFlight());
        assertNull(tracker.getProbePayload(QuicSentPacketTracker.APPLICATION));
        clock.addAndGet(tracker.getApplicationProbeTimeout() + 1);
        assertTrue(tracker.isPtoExpired());
    }

    private static void assertEvent(QuicSentPacketTracker.PmtuProbeEvent event, long pn, int size, long generation, boolean acked, boolean lostBeforeAck) {
        assertEquals(pn, event.packetNumber);
        assertEquals(size, event.size);
        assertEquals(generation, event.pathGeneration);
        assertEquals(acked, event.acknowledged);
        assertEquals(lostBeforeAck, event.previouslyLost);
    }
}
