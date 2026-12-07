/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

final class QuicStreamState {
    final            long       streamId;
    private final    AtomicLong sendOffset;
    private volatile long       maxDataSize;
    long    lastActivityNanos = System.nanoTime();
    boolean idleExpired;
    long    peerSendLimit;
    volatile boolean           sendReset;
    volatile boolean           finSent;
    private  boolean           finAcknowledged;
    private  boolean           resetAcknowledged;
    volatile boolean           receiveDelivered;
    private  long              acknowledgedSendBytes;
    final    QuicBlockedSignal blocked = new QuicBlockedSignal();
    final    QuicReceiveWindow receiveWindow;
    long receivedEnd;
    long finalSize = -1;
    volatile boolean       receiveFinished;
    volatile boolean       receiveStopped;
    final    AtomicBoolean deliveryActive = new AtomicBoolean();

    QuicStreamState(long streamId, long maxDataSize, long peerSendLimit, long receiveLimit) {
        this.streamId = streamId;
        this.maxDataSize = maxDataSize;
        this.peerSendLimit = peerSendLimit;
        this.receiveWindow = new QuicReceiveWindow(receiveLimit);
        this.sendOffset = new AtomicLong(0);
    }

    long getStreamId() {
        return this.streamId;
    }

    boolean isSendComplete() {
        return this.finAcknowledged && this.acknowledgedSendBytes == getSendOffset();
    }

    long getSendOffset() {
        return this.sendOffset.get();
    }

    void addSendOffset(long delta) {
        this.sendOffset.addAndGet(delta);
    }

    long getMaxDataSize() {
        return this.maxDataSize;
    }

    void updateMaxDataSize(long newMaxDataSize) {
        this.maxDataSize = Math.max(this.maxDataSize, newMaxDataSize);
    }

    void acknowledgeOutput(byte[] frame, int type, int dataOffset) {
        if (type == QuicFrameType.RESET_STREAM) {
            this.resetAcknowledged = true;
            return;
        }
        int pos = dataOffset;
        if (QuicFrameType.streamOff(type)) {
            pos += (int) QuicVarInt.decode(frame, pos)[1];
        }
        // New writes cover disjoint byte ranges, and recovery reuses the original frame array.
        this.acknowledgedSendBytes += QuicFrameType.streamLen(type) ? QuicVarInt.decode(frame, pos)[0] : frame.length - pos;
        this.finAcknowledged |= QuicFrameType.streamFin(type);
    }

    boolean isTerminal(boolean receiveOnly) {
        boolean bidirectional = (this.streamId & 2) == 0;
        boolean inputComplete = this.receiveDelivered || !bidirectional && !receiveOnly;
        boolean outputComplete = receiveOnly || this.resetAcknowledged || isSendComplete();
        return inputComplete && outputComplete;
    }
}
