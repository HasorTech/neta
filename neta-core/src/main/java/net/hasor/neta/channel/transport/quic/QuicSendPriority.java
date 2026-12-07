/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.HashMap;
import java.util.Map;
import java.util.function.LongPredicate;

/** Schedules active STREAM and DATAGRAM writers. The connection lock also protects the send-credit check. */
final class QuicSendPriority {
    private final Map<Long, Integer> activeStreamPriorities = new HashMap<>();
    private       Integer            activeDatagramPriority;
    private       long               lastPriorityStream     = -1;

    void registerStream(long streamId, int priority) {
        this.activeStreamPriorities.put(streamId, priority);
    }

    void updateStream(long streamId, int priority) {
        this.activeStreamPriorities.replace(streamId, priority);
    }

    void unregisterStream(long streamId) {
        this.activeStreamPriorities.remove(streamId);
        if (this.lastPriorityStream == streamId) {
            this.lastPriorityStream = -1;
        }
    }

    void registerDatagram(int priority) {
        this.activeDatagramPriority = priority;
    }

    void clearDatagram() {
        this.activeDatagramPriority = null;
    }

    boolean canSendDatagram(int priority, LongPredicate canSend) {
        for (Map.Entry<Long, Integer> entry : this.activeStreamPriorities.entrySet()) {
            if (entry.getValue() >= priority) {
                continue;
            }
            if (canSend.test(entry.getKey())) {
                return false;
            }
        }
        return true;
    }

    boolean canSendStream(long streamId, LongPredicate canSend) {
        if (!this.activeStreamPriorities.containsKey(streamId)) {
            return true;
        }
        int bestPriority = Integer.MAX_VALUE;
        long first = Long.MAX_VALUE;
        long next = Long.MAX_VALUE;
        for (Map.Entry<Long, Integer> entry : this.activeStreamPriorities.entrySet()) {
            if (!canSend.test(entry.getKey())) {
                continue;
            }
            int priority = entry.getValue();
            if (priority < bestPriority) {
                bestPriority = priority;
                first = entry.getKey();
                next = entry.getKey() > this.lastPriorityStream ? entry.getKey() : Long.MAX_VALUE;
            } else if (priority == bestPriority) {
                first = Math.min(first, entry.getKey());
                if (entry.getKey() > this.lastPriorityStream) {
                    next = Math.min(next, entry.getKey());
                }
            }
        }
        if (this.activeDatagramPriority != null && this.activeDatagramPriority < bestPriority) {
            return false;
        }
        return first == Long.MAX_VALUE || streamId == (next == Long.MAX_VALUE ? first : next);
    }

    boolean hasDatagramPriority(int priority) {
        return Integer.valueOf(priority).equals(this.activeDatagramPriority);
    }

    void streamSent(long streamId) {
        this.lastPriorityStream = streamId;
    }

    void clear() {
        this.activeStreamPriorities.clear();
        this.activeDatagramPriority = null;
        this.lastPriorityStream = -1;
    }
}
