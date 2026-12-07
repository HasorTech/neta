/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;

final class QuicBlockedSignal {
    private long   limit = -1;
    private long   sentAt;
    private byte[] lastFrame;

    boolean due(long currentLimit, long now, long interval, boolean idle) {
        return this.lastFrame == null || this.limit != currentLimit || idle && now - this.sentAt >= interval;
    }

    void sent(long currentLimit, long now, byte[] frame) {
        this.limit = currentLimit;
        this.sentAt = now;
        this.lastFrame = frame;
    }

    void lost(byte[] frame) {
        if (this.lastFrame == frame) {
            this.lastFrame = null;
        }
    }
}
