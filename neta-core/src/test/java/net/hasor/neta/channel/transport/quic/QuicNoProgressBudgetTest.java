/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicNoProgressBudgetTest {
    @Test
    void repeatedNoOpControlFramesExhaustBudgetButProgressDoesNot() {
        AtomicLong now = new AtomicLong(1);
        QuicNoProgressBudget idle = new QuicNoProgressBudget(now::get);
        assertFalse(idle.observe(QuicNoProgressBudget.LIMIT, 0));
        assertTrue(idle.observe(1, 0));

        QuicNoProgressBudget active = new QuicNoProgressBudget(now::get);
        assertFalse(active.observe(QuicNoProgressBudget.LIMIT + 1, 257));
        assertTrue(active.observe(16, 0));
    }

    @Test
    void oldNoOpTrafficDoesNotCloseAHealthyConnection() {
        AtomicLong now = new AtomicLong(1);
        QuicNoProgressBudget budget = new QuicNoProgressBudget(now::get);
        assertFalse(budget.observe(QuicNoProgressBudget.LIMIT, 0));
        now.addAndGet(TimeUnit.MINUTES.toNanos(1));
        assertFalse(budget.observe(1, 0));
    }
}
