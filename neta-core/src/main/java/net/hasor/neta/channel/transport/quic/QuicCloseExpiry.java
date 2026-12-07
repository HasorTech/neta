/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.DefaultSoTask;

/** Retains closing and draining routes until their monotonic three-PTO deadline. */
final class QuicCloseExpiry extends DefaultSoTask {
    private final long deadline;

    QuicCloseExpiry(long deadline) {
        this.deadline = deadline;
    }

    static long deadlineAfter(long ptoMillis) {
        long pto = Math.min(Long.MAX_VALUE / 3_000_000, Math.max(1, ptoMillis));
        return System.nanoTime() + 3 * TimeUnit.MILLISECONDS.toNanos(pto);
    }

    @Override
    protected void doWork(int retryCnt) {
        long remaining = this.deadline - System.nanoTime();
        if (remaining <= 0) {
            finishTask();
        } else {
            long millis = 1 + TimeUnit.NANOSECONDS.toMillis(remaining - 1);
            delayTask((int) Math.min(Integer.MAX_VALUE, millis), TimeUnit.MILLISECONDS);
        }
    }
}
