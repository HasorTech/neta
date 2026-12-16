/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class QuicPathMtuDiscoveryTest {
    @Test
    void onlyAcknowledgementRaisesThePathLimit() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        assertEquals(1200, path.currentSize());
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1200));
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1453));
        assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1452));
        assertEquals(1452, path.nextProbeSize());
        path.probeSent(10, 1452);
        assertEquals(0, path.nextProbeSize());
        assertEquals(1200, path.currentSize());
        path.probeAcked(11);
        assertEquals(1200, path.currentSize());
        path.probeAcked(10);
        assertEquals(1452, path.currentSize());
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1452));
        assertEquals(Long.MAX_VALUE, path.nextDelayMillis());
    }

    @Test
    void threeLossesKeepLastValidatedSizeAndRetryAfterCooldown() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1600, now::get, () -> 1000);
        assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1400));
        for (int attempt = 0; attempt < 3; attempt++) {
            assertEquals(1400, path.nextProbeSize());
            path.probeSent(attempt + 1, 1400);
            path.probeLost(attempt + 1);
            if (attempt < 2) {
                assertEquals(0, path.nextProbeSize());
                now.addAndGet(999);
                assertEquals(0, path.nextProbeSize());
                now.incrementAndGet();
            }
        }
        assertEquals(1200, path.currentSize());
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1400));
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1500));
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1200));
        now.addAndGet(599_999);
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1400));
        now.incrementAndGet();
        assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1400));
        assertEquals(1400, path.nextProbeSize());
    }

    @Test
    void timeoutAndLateAcknowledgementDoNotConfuseAttempts() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        path.request(1300);
        path.probeSent(20, 1300);
        now.set(15_999);
        assertEquals(1, path.nextDelayMillis());
        assertEquals(0, path.nextProbeSize());
        now.incrementAndGet();
        assertEquals(1300, path.nextProbeSize());
        path.probeSent(21, 1300);
        path.probeLost(20);
        assertEquals(0, path.nextProbeSize(), "loss for an old packet cannot cancel the new attempt");
        path.probeAcked(20);
        assertEquals(1300, path.currentSize());
        path.probeLost(21);
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1300));
    }

    @Test
    void smallerDemandCanProceedAfterLargerProbeFails() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1600, now::get, () -> 1000);
        path.request(1500);
        for (int i = 0; i < 3; i++) {
            assertEquals(1500, path.nextProbeSize());
            path.probeSent(i, 1500);
            now.addAndGet(16_000);
        }
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1500));
        assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1252));
        assertEquals(1252, path.nextProbeSize());
        path.probeSent(4, 1252);
        path.probeAcked(4);
        assertEquals(1252, path.currentSize());
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1500));
    }

    @Test
    void pathsKeepIndependentLimitsAndEvidence() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery oldPath = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        QuicPathMtuDiscovery newPath = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        oldPath.request(1452);
        oldPath.probeSent(32, 1452);
        oldPath.probeAcked(32);
        assertEquals(1452, oldPath.currentSize());
        assertEquals(1200, newPath.currentSize());
        newPath.probeAcked(32);
        assertEquals(1200, newPath.currentSize());
        oldPath.request(1452);
        oldPath.reset();
        oldPath.probeAcked(32);
        assertEquals(1200, oldPath.currentSize());
        assertEquals(QuicPathMtuDiscovery.SEARCHING, oldPath.request(1452));
    }

    @Test
    void localTooLargeErrorConsumesNoPacketNumberAndHonorsRetryDelay() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        path.request(1452);
        for (int i = 0; i < 3; i++) {
            assertEquals(1452, path.nextProbeSize());
            path.probeSendFailed(1452);
            path.probeAcked(-1);
            assertEquals(1200, path.currentSize());
            if (i < 2) {
                now.addAndGet(999);
                assertEquals(0, path.nextProbeSize());
                now.incrementAndGet();
            }
        }
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1452));
    }

    @Test
    void largeDataLossRequiresNewEvidenceBeforeChangingTheMaximum() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1452, now::get, () -> 1000);
        path.request(1452);
        path.probeSent(1, 1452);
        path.probeAcked(1);
        path.largeDatagramLost(1200);
        assertEquals(0, path.nextProbeSize());
        path.largeDatagramLost(1452);
        assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1452));
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1200));
        path.probeSent(2, 1452);
        path.probeAcked(2);
        assertEquals(QuicPathMtuDiscovery.READY, path.request(1452));

        path.largeDatagramLost(1452);
        for (long packetNumber = 3; packetNumber <= 5; packetNumber++) {
            assertEquals(1452, path.nextProbeSize());
            path.probeSent(packetNumber, 1452);
            now.addAndGet(16_000);
        }
        assertEquals(QuicPathMtuDiscovery.TOO_LARGE, path.request(1452));
        path.probeAcked(5);
        assertEquals(1200, path.currentSize());
        assertEquals(1200, path.nextProbeSize());
        path.probeSent(6, 1200);
        path.probeAcked(6);
        assertFalse(path.isUnusable());
        assertEquals(Long.MAX_VALUE, path.nextDelayMillis());
    }

    @Test
    void onlyBasePacketsFromThisProbeRoundConfirmThePath() {
        AtomicLong now = new AtomicLong();
        QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1300, now::get, () -> 1000);
        path.request(1300);
        path.probeSent(1, 1300);
        path.probeAcked(1);
        path.largeDatagramLost(1300);
        for (long pn = 2; pn <= 4; pn++) {
            path.probeSent(pn, 1300);
            path.probeLost(pn);
            now.addAndGet(1000);
        }

        path.probeSendFailed(1200);
        path.pathPacketsAcked(-1, 5);
        assertEquals(1000, path.nextDelayMillis(), "a local send failure provides no evidence");
        now.addAndGet(1000);
        path.probeSent(6, 1200);
        path.pathPacketsAcked(-1, 5);
        assertEquals(16_000, path.nextDelayMillis(), "an older base-size packet cannot end probing");
        path.pathPacketsAcked(-1, 7);
        assertEquals(Long.MAX_VALUE, path.nextDelayMillis());
    }

    @Test
    void onlyThreeCorroboratedBaseLossesRejectThePath() {
        for (boolean corroborateEveryRound : new boolean[] { true, false }) {
            AtomicLong now = new AtomicLong();
            QuicPathMtuDiscovery path = new QuicPathMtuDiscovery(1300, now::get, () -> 1000);
            assertEquals(QuicPathMtuDiscovery.SEARCHING, path.request(1300));
            path.probeSent(1, 1300);
            path.probeAcked(1);
            path.largeDatagramLost(1300);
            for (long pn = 2; pn <= 4; pn++) {
                path.probeSent(pn, 1300);
                path.probeLost(pn);
                now.addAndGet(1000);
            }
            for (long pn = 5; pn <= 9; pn += 2) {
                assertEquals(1200, path.nextProbeSize());
                path.probeSent(pn, 1200);
                if (corroborateEveryRound || pn == 5) {
                    path.pathPacketsAcked(pn + 1, -1);
                }
                path.probeLost(pn);
                now.addAndGet(1000);
            }
            assertEquals(corroborateEveryRound, path.isUnusable());
        }
    }
}
