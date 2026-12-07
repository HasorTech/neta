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
import net.hasor.cobble.concurrent.future.BasicFuture;

/** Owns deferred control frames and their memory budget under the connection monitor. */
final class QuicPendingControls {
    private static final int MAX_FRAMES = 256;
    private static final int MAX_BYTES  = 65536;

    private final ArrayDeque<PendingControl> queue = new ArrayDeque<>();
    private       int                        bytes;

    boolean offer(byte[] frame, BasicFuture<QuicChannel> future, QuicPeerPath path, boolean managedChallenge) {
        if (this.queue.size() >= MAX_FRAMES || frame.length > MAX_BYTES - this.bytes) {
            return false;
        }
        this.queue.addLast(new PendingControl(frame, future, path, managedChallenge));
        this.bytes += frame.length;
        return true;
    }

    boolean isEmpty() {
        return this.queue.isEmpty();
    }

    int size() {
        return this.queue.size();
    }

    PendingControl peekFirst() {
        return this.queue.peekFirst();
    }

    void removeFirst() {
        this.bytes -= this.queue.removeFirst().frame.length;
    }

    void rotateHead() {
        this.queue.addLast(this.queue.removeFirst());
    }

    List<PendingControl> detachAll() {
        List<PendingControl> pending = new ArrayList<>(this.queue);
        this.queue.clear();
        this.bytes = 0;
        return pending;
    }

    static final class PendingControl {
        final byte[]                   frame;
        final BasicFuture<QuicChannel> future;
        final QuicPeerPath             path;
        final boolean                  managedChallenge;

        private PendingControl(byte[] frame, BasicFuture<QuicChannel> future, QuicPeerPath path, boolean managedChallenge) {
            this.frame = frame;
            this.future = future;
            this.path = path;
            this.managedChallenge = managedChallenge;
        }
    }
}
