/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetMonitor;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoCloseEvent;
import net.hasor.neta.channel.SoEvent;

/** One idle deadline per server peer, independent of the shared UDP socket. */
final class UdpPeerMonitor extends NetMonitor {
    private final long    idleNanos;
    private       long    deadline = System.nanoTime();
    private       boolean expired;

    UdpPeerMonitor(long idleMs) {
        this.idleNanos = TimeUnit.MILLISECONDS.toNanos(idleMs);
    }

    @Override
    protected void onActive(ProtoContext context) {
        this.renew();
        context.schedule(() -> this.checkIdle(context), this.idleNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public void updateSndCounter(long update) {
        super.updateSndCounter(update);
        this.renew();
    }

    @Override
    protected void onEvent(SoEvent event) {
        if (!(event.getData() instanceof SoCloseEvent)) {
            this.renew();
        }
    }

    boolean renew() {
        return this.renew(this.idleNanos);
    }

    synchronized boolean renew(long nanos) {
        if (this.expired) {
            return false;
        }
        long now = System.nanoTime();
        if (this.deadline - now < nanos) {
            this.deadline = now + nanos;
        }
        return true;
    }

    private void checkIdle(ProtoContext context) {
        // A renewal only moves the deadline. Re-arm the single timer when it fires.
        long remaining;
        synchronized (this) {
            remaining = this.deadline - System.nanoTime();
            this.expired = remaining <= 0;
        }

        if (remaining > 0) {
            context.schedule(() -> this.checkIdle(context), remaining, TimeUnit.NANOSECONDS);
        } else {
            context.getChannel().close();
        }
    }
}
