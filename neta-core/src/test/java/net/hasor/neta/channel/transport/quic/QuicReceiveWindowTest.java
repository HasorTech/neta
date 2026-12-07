/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class QuicReceiveWindowTest {
    @Test
    void replenishmentTracksReleaseAndBecomesEffectiveOnlyAfterSend() {
        QuicReceiveWindow window = new QuicReceiveWindow(64);
        window.release(31);
        assertEquals(-1, window.nextLimit());
        window.release(1);
        assertEquals(96, window.nextLimit());
        assertEquals(64, window.limit());
        assertEquals(-1, window.nextLimit());

        window.advertised(96);
        window.release(32);
        assertEquals(128, window.nextLimit());
        assertEquals(96, window.limit());
    }

    @Test
    void manualCreditIsMonotonicAndOffsetGrowthSaturates() {
        long maximum = (1L << 62) - 1;
        QuicReceiveWindow window = new QuicReceiveWindow(64);
        window.advertised(maximum - 16);
        window.advertised(128);
        window.release(maximum - 16);
        assertEquals(maximum, window.nextLimit());
        window.advertised(maximum);
        assertEquals(-1, window.nextLimit());
    }
}
