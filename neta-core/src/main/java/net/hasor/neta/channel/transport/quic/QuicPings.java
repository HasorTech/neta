/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.logging.Logger;

/** Owns application PINGs waiting for transmission or acknowledgment. */
final class QuicPings {
    private static final Logger                  logger  = Logger.getLogger(QuicPings.class);
    private final        Object                  connectionLock;
    private final        Map<Long, PendingPing>  sent    = new ConcurrentHashMap<>();
    private final        ArrayDeque<PendingPing> waiting = new ArrayDeque<>();

    QuicPings(Object connectionLock) {
        this.connectionLock = connectionLock;
    }

    boolean hasWaiting() {
        return !this.waiting.isEmpty();
    }

    PendingPing firstWaiting() {
        return this.waiting.peekFirst();
    }

    void removeFirstWaiting() {
        this.waiting.removeFirst();
    }

    int sentCount() {
        return this.sent.size();
    }

    int count() {
        return this.sent.size() + this.waiting.size();
    }

    boolean isEmpty() {
        return this.waiting.isEmpty() && this.sent.isEmpty();
    }

    boolean contains(long packetNumber) {
        return this.sent.containsKey(packetNumber);
    }

    void enqueue(PendingPing ping) {
        this.waiting.addLast(ping);
        ping.future.onFinal(future -> {
            synchronized (this.connectionLock) {
                this.waiting.remove(ping);
            }
        });
    }

    void recordSent(long packetNumber, PendingPing ping) {
        ping.sentTimeNanos = System.nanoTime();
        this.sent.put(packetNumber, ping);
        ping.future.onFinal(future -> this.sent.remove(packetNumber));
    }

    List<PendingPing> detachAll() {
        var pings = new ArrayList<>(this.sent.values());
        this.sent.clear();
        pings.addAll(this.waiting);
        this.waiting.clear();
        return pings;
    }

    List<PendingPing> detachExpired(long now) {
        List<PendingPing> expired = null;
        // A later request can expire before an earlier one that has no deadline.
        for (var it = this.waiting.iterator(); it.hasNext(); ) {
            PendingPing ping = it.next();
            if (ping.timedOut(now)) {
                it.remove();
                if (expired == null) {
                    expired = new ArrayList<>();
                }
                expired.add(ping);
            }
        }

        for (var entry : this.sent.entrySet()) {
            PendingPing ping = entry.getValue();
            if (ping.timedOut(now) && this.sent.remove(entry.getKey(), ping)) {
                if (expired == null) {
                    expired = new ArrayList<>();
                }
                expired.add(ping);
            }
        }
        return expired;
    }

    List<PendingPing> detachAcknowledged(List<long[]> ranges) {
        List<PendingPing> acknowledged = null;
        for (var entry : this.sent.entrySet()) {
            long number = entry.getKey();
            PendingPing ping = entry.getValue();
            if (QuicSentPacketTracker.isAcked(number, ranges, true) && this.sent.remove(number, ping)) {
                if (acknowledged == null) {
                    acknowledged = new ArrayList<>();
                }
                acknowledged.add(ping);
            }
        }
        return acknowledged;
    }

    static void complete(List<PendingPing> pings, long receivedAt) {
        if (pings == null) {
            return;
        }
        for (PendingPing ping : pings) {
            try {
                ping.future.completed(Math.max(0, TimeUnit.NANOSECONDS.toMillis(receivedAt - ping.sentTimeNanos)));
            } catch (Throwable callbackFailure) {
                logger.error("QUIC PING completion listener threw", callbackFailure);
            }
        }
    }

    static void timeout(List<PendingPing> pings) {
        if (pings == null) {
            return;
        }
        for (PendingPing ping : pings) {
            try {
                ping.future.failed(new TimeoutException("PING timeout after " + ping.timeoutMs + "ms"));
            } catch (Throwable callbackFailure) {
                logger.error("QUIC PING timeout listener threw", callbackFailure);
            }
        }
    }

    static void fail(List<PendingPing> pings, Throwable cause) {
        for (PendingPing ping : pings) {
            try {
                ping.future.failed(cause);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC PING failure listener threw", callbackFailure);
            }
        }
    }

    static final class PendingPing {
        final BasicFuture<Long> future;
        long sentTimeNanos;
        final long timeoutMs;
        final long deadlineNanos;

        PendingPing(BasicFuture<Long> future, long requestedAt, long timeoutMs) {
            this.future = future;
            this.timeoutMs = timeoutMs;
            this.deadlineNanos = requestedAt + Math.min(Long.MAX_VALUE / 4, TimeUnit.MILLISECONDS.toNanos(Math.max(0, timeoutMs)));
        }

        boolean timedOut(long now) {
            return this.timeoutMs > 0 && now - this.deadlineNanos >= 0;
        }
    }

}
