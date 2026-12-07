/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.container;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.HttpContext;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2FrameStatus;
import net.hasor.nhttp.server.internal.HttpCodecActivity;

/**
 * Holds per-connection metadata tracked by {@link ConnectionManager}.
 *
 * <p>Activity updates and idle eviction share the channel monitor with protocol
 * processing. This keeps the final idle check and close decision serialized with
 * newly admitted requests.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
class ConnectionInfo {
    final         NetChannel    channel;
    private final AtomicInteger activeRequestCount = new AtomicInteger(0);
    private final AtomicLong    lastActiveTimeNanos;
    private       long          lastReceiveTime;
    private       long          lastSendTime;
    private       long          receivedBytes;
    private       long          sentBytes;

    ConnectionInfo(NetChannel channel) {
        this.channel = channel;
        this.lastActiveTimeNanos = new AtomicLong(System.nanoTime());
        this.observeTransport();
    }

    /** Called when a new request starts on this connection. */
    void requestStarted() {
        synchronized (this.channel) {
            this.activeRequestCount.incrementAndGet();
            this.lastActiveTimeNanos.set(System.nanoTime());
        }
    }

    /** Called when a request completes on this connection. */
    void requestCompleted() {
        synchronized (this.channel) {
            // Publish the renewed deadline before making the connection idle.
            this.lastActiveTimeNanos.set(System.nanoTime());
            this.activeRequestCount.decrementAndGet();
        }
    }

    /** Called under the channel monitor; transport changes renew the monotonic idle budget. */
    boolean isIdle(long idleMillis) {
        if (this.observeTransport() || this.hasProtocolActivity()) {
            this.lastActiveTimeNanos.set(System.nanoTime());
            return false;
        }

        return this.activeRequestCount.get() == 0 && (System.nanoTime() - this.lastActiveTimeNanos.get()) >= TimeUnit.MILLISECONDS.toNanos(idleMillis);
    }

    private boolean hasProtocolActivity() {
        HttpContext http1 = this.channel.findProtoContext(HttpContext.class);
        if (http1 != null) {
            return http1.isTransparentMode() || HttpCodecActivity.hasHttp1Exchange(http1);
        }

        Http2Context http2 = this.channel.findProtoContext(Http2Context.class);
        if (http2 != null) {
            if (http2.hasTrackedStreams()) {
                return true;
            }

            Http2FrameStatus frames = http2.frameStatus();
            return HttpCodecActivity.hasPendingFrames(frames) || !frames.getDecodedMessageStreamIds().isEmpty();
        }
        return false;
    }

    private boolean observeTransport() {
        // Epoch timestamps are change markers only, never timeout arithmetic. Their
        // volatile reads also publish the corresponding transport byte counters.
        long receivedAt = this.channel.getLastRcvTime();
        long sentAt = this.channel.getLastSndTime();
        long received = this.channel.getRcvBytes();
        long sent = this.channel.getSndBytes();

        boolean changed = receivedAt != this.lastReceiveTime || sentAt != this.lastSendTime || received != this.receivedBytes || sent != this.sentBytes;

        this.lastReceiveTime = receivedAt;
        this.lastSendTime = sentAt;
        this.receivedBytes = received;
        this.sentBytes = sent;
        return changed;
    }
}
