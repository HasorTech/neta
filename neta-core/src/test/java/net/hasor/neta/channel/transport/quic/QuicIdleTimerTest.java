/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class QuicIdleTimerTest {
    @Test
    public void streamIdleDelayUsesElapsedNanosAndRoundsUpAtClockWrap() {
        long start = Long.MAX_VALUE - TimeUnit.MILLISECONDS.toNanos(1);
        long end = start + TimeUnit.MILLISECONDS.toNanos(5);
        assertEquals(Long.MAX_VALUE, QuicChannelAsync.streamIdleDelay(0, start, end));
        assertEquals(5, QuicChannelAsync.streamIdleDelay(5, start, start - 1));
        assertEquals(1, QuicChannelAsync.streamIdleDelay(5, start, end - 1));
        assertEquals(0, QuicChannelAsync.streamIdleDelay(5, start, end));
        assertEquals(Long.MAX_VALUE - 5, QuicChannelAsync.streamIdleDelay(Long.MAX_VALUE, start, end));
    }

    @Test
    public void applyingPeerLimitDuringHandshakePreservesElapsedTimeAndFirstSendState() {
        AtomicLong now = new AtomicLong();
        QuicIdleTimer timer = new QuicIdleTimer(0, 0, now::get);
        timer.received();
        now.set(TimeUnit.SECONDS.toNanos(1));
        timer.sent(true);
        now.set(TimeUnit.SECONDS.toNanos(61));
        assertEquals(Long.MAX_VALUE, timer.remainingMillis(1));
        timer.setPeerTimeout(61000);
        timer.sent(true);
        assertEquals(1000, timer.remainingMillis(1));
        timer.setPeerTimeout(50000);
        assertEquals(0, timer.remainingMillis(1));
        timer.received();
        assertEquals(50000, timer.remainingMillis(1));
    }

    @Test
    public void minimumNonzeroLimitIsUsed() {
        AtomicLong now = new AtomicLong();
        assertEquals(300, new QuicIdleTimer(400, 300, now::get).remainingMillis(1));
        assertEquals(300, new QuicIdleTimer(300, 400, now::get).remainingMillis(1));
        assertEquals(300, new QuicIdleTimer(0, 300, now::get).remainingMillis(1));
        assertEquals(300, new QuicIdleTimer(300, 0, now::get).remainingMillis(1));
        assertEquals(Long.MAX_VALUE, new QuicIdleTimer(0, 0, now::get).remainingMillis(1000));
    }

    @Test
    public void threeProbeTimeoutsAreAllowedBeforeExpiration() {
        AtomicLong now = new AtomicLong();
        QuicIdleTimer timer = new QuicIdleTimer(100, 200, now::get);
        assertEquals(300, timer.remainingMillis(100));
        now.set(TimeUnit.MILLISECONDS.toNanos(299));
        assertEquals(1, timer.remainingMillis(100));
        now.incrementAndGet();
        assertEquals(1, timer.remainingMillis(100));
        now.set(TimeUnit.MILLISECONDS.toNanos(300));
        assertEquals(0, timer.remainingMillis(100));
    }

    @Test
    public void onlyFirstElicitingSendAfterReceiveExtendsIdle() {
        AtomicLong now = new AtomicLong();
        QuicIdleTimer timer = new QuicIdleTimer(100, 0, now::get);
        now.set(TimeUnit.MILLISECONDS.toNanos(50));
        timer.sent(false);
        assertEquals(50, timer.remainingMillis(1));
        timer.sent(true);
        assertEquals(100, timer.remainingMillis(1));
        now.set(TimeUnit.MILLISECONDS.toNanos(100));
        timer.sent(true);
        assertEquals(50, timer.remainingMillis(1));
        timer.received();
        assertEquals(100, timer.remainingMillis(1));
        now.set(TimeUnit.MILLISECONDS.toNanos(150));
        timer.sent(true);
        assertEquals(100, timer.remainingMillis(1));
    }

    @Test
    public void clockWrapAndNegativeOriginRemainValid() {
        AtomicLong now = new AtomicLong(Long.MAX_VALUE - TimeUnit.MILLISECONDS.toNanos(20));
        QuicIdleTimer timer = new QuicIdleTimer(100, 0, now::get);
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(50));
        assertEquals(50, timer.remainingMillis(1));
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(50));
        assertEquals(0, timer.remainingMillis(1));
    }

    @Test
    public void hugeTimeoutAndProbeDurationDoNotOverflow() {
        AtomicLong now = new AtomicLong(-123);
        long maximumParameter = (1L << 62) - 1;
        QuicIdleTimer timer = new QuicIdleTimer(maximumParameter, 0, now::get);
        assertEquals(maximumParameter, timer.remainingMillis(1));
        // Advance in intervals shorter than the nanoTime subtraction horizon.
        for (int i = 1; i <= 4; i++) {
            now.addAndGet(TimeUnit.DAYS.toNanos(100_000));
            assertEquals(maximumParameter - i * TimeUnit.DAYS.toMillis(100_000), timer.remainingMillis(1));
        }
        assertEquals(Long.MAX_VALUE, new QuicIdleTimer(1, 0, now::get).remainingMillis(Long.MAX_VALUE));
    }
}
