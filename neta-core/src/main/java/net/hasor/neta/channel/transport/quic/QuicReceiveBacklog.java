/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Iterator;
import java.util.LinkedHashSet;

/** Tracks streams waiting for receive admission in FIFO order, with at most one scheduled wake. */
final class QuicReceiveBacklog {
    private final LinkedHashSet<Long> blockedStreams = new LinkedHashSet<>();
    private       boolean             wakeScheduled;

    synchronized void block(long streamId) {
        this.blockedStreams.add(streamId);
    }

    synchronized boolean isBlocked(long streamId) {
        return this.blockedStreams.contains(streamId);
    }

    synchronized void remove(long streamId) {
        this.blockedStreams.remove(streamId);
    }

    synchronized boolean deferBehindBlockedStreams(long streamId) {
        if (this.blockedStreams.isEmpty()) {
            return false;
        }
        this.blockedStreams.add(streamId);
        return true;
    }

    synchronized boolean scheduleWake() {
        if (this.blockedStreams.isEmpty() || this.wakeScheduled) {
            return false;
        }
        this.wakeScheduled = true;
        return true;
    }

    synchronized int beginWake() {
        this.wakeScheduled = false;
        return this.blockedStreams.size();
    }

    synchronized Long poll() {
        Iterator<Long> iterator = this.blockedStreams.iterator();
        if (!iterator.hasNext()) {
            return null;
        }
        long streamId = iterator.next();
        iterator.remove();
        return streamId;
    }

    synchronized void clear() {
        this.blockedStreams.clear();
    }
}
