/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.HttpContent;

/**
 * Strategy controlling IO-thread behaviour when the per-request {@link BodyChannel} queue is full.
 *
 * <p>When the worker thread (consumer) is too slow, new {@link HttpContent} chunks cannot be
 * enqueued. The strategy decides whether to wait for a retry or reject immediately.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
@FunctionalInterface
public interface BackpressureStrategy {

    /**
     * Called by the IO thread when the {@link BodyChannel} queue is full.
     *
     * @param channel the current connection
     * @param content the borrowed chunk that could not be enqueued; the strategy must not release it
     * The callback must return promptly, without sleeping or waiting for a consumer.
     * @return an immediate rejection or a bounded asynchronous wait decision
     */
    Decision onQueueFull(NetChannel channel, HttpContent content);

    // -------------------------------------------------------------------------
    // Built-in strategies
    // -------------------------------------------------------------------------

    /**
     * Fail-fast strategy: reject immediately when the queue is full.
     * The IO thread sends a 503 response and closes HTTP/1 connections; HTTP/2 rejection
     * is scoped to the request stream.
     * Best suited for environments with strict memory/resource budgets.
     */
    BackpressureStrategy FAST_FAIL = (channel, content) -> Decision.reject();

    /**
     * Creates a bounded-wait strategy. Capacity notifications retry admission without blocking
     * the IO thread; the request is rejected if its deadline or bounded staging capacity is exhausted.
     *
     * <p>Waiting data stays in the existing bounded protocol queue. This policy does not
     * increase the body queue capacity or grant additional HTTP/2 receive credit.</p>
     *
     * @param maxWaitMillis maximum number of milliseconds to wait before giving up
     * @return the limited-wait strategy
     */
    static BackpressureStrategy limitedWait(long maxWaitMillis) {
        Decision decision = Decision.waitFor(maxWaitMillis);
        return (channel, content) -> decision;
    }

    /** Immutable policy result; queue ownership and deadline scheduling belong to the body channel. */
    final class Decision {
        private static final Decision REJECT = new Decision(0);
        private final        long     maxWaitMillis;

        private Decision(long maxWaitMillis) {
            this.maxWaitMillis = maxWaitMillis;
        }

        public static Decision reject() {
            return REJECT;
        }

        public static Decision waitFor(long maxWaitMillis) {
            if (maxWaitMillis < 0 || maxWaitMillis > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("maxWaitMillis must be between 0 and Integer.MAX_VALUE");
            }
            return maxWaitMillis == 0 ? REJECT : new Decision(maxWaitMillis);
        }

        public long maxWaitMillis() {
            return this.maxWaitMillis;
        }
    }
}
