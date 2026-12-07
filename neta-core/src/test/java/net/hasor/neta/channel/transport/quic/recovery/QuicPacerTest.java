/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.recovery;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicPacerTest {
    @Test
    void fractionalRttAppliesToBothSentBytesAndNextDeadline() {
        QuicPacer pacer = new QuicPacer();
        pacer.sent(12_000, 0, 12_000, 1.5, 12_000);
        // 600 bytes have accrued after 60 microseconds at 10 MB/s.
        pacer.sent(600, 60_000, 12_000, 1.5, 12_000);
        assertEquals(120_000, pacer.delay(1200, 60_000, 12_000, 1.5, 12_000));
        assertEquals(1, pacer.delay(1200, 179_999, 12_000, 1.5, 12_000));
        assertEquals(0, pacer.delay(1200, 180_000, 12_000, 1.5, 12_000));
    }

    @Test
    void burstCapacityRefillsAtWindowRateEvenAfterIdle() {
        QuicPacer pacer = new QuicPacer();
        long now = 10_000;
        for (int i = 0; i < 10; i++) {
            assertEquals(0, pacer.delay(1200, now, 24_000, 100, 12_000));
            pacer.sent(1200, now, 24_000, 100, 12_000);
        }
        assertEquals(4_000_000, pacer.delay(1200, now, 24_000, 100, 12_000));
        assertEquals(2_000_000, pacer.delay(1200, now + 2_000_000, 24_000, 100, 12_000));
        assertTrue(pacer.delay(12_001, now + 2_000_000_000, 24_000, 100, 12_000) > 0);
        assertEquals(0, pacer.delay(12_000, now + 2_000_000_000, 24_000, 100, 12_000));
    }

    @Test
    void blockedWriteConsumesNothingButPtoRemainsCharged() {
        QuicPacer pacer = new QuicPacer();
        long now = 10_000;
        assertEquals(0, pacer.delay(12_000, now, 24_000, 100, 12_000));
        assertEquals(0, pacer.delay(12_000, now, 24_000, 100, 12_000));
        pacer.sent(12_000, now, 24_000, 100, 12_000);
        pacer.sent(1200, now, 24_000, 100, 12_000);
        assertEquals(8_000_000, pacer.delay(1200, now, 24_000, 100, 12_000));
    }
}
