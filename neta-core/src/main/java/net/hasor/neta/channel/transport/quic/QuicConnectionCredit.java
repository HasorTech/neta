/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;

/** Connection-wide STREAM accounting. The connection monitor guards multi-field updates. */
final class QuicConnectionCredit {
    private final    QuicReceiveWindow receiveWindow;
    private final    QuicFlowControl   flowControl;
    private volatile long              maximum;
    private          long              peerSendLimit;
    private          long              streamBytesSent;
    private          long              streamBytesReceived;

    QuicConnectionCredit(long peerLimit, long localLimit, QuicFlowControl flowControl) {
        this.peerSendLimit = peerLimit;
        this.maximum = Math.min(peerLimit, localLimit);
        this.receiveWindow = new QuicReceiveWindow(localLimit);
        this.flowControl = flowControl;
    }

    long sendAllowance(QuicStreamState stream, long offset) {
        return Math.min(this.peerSendLimit - this.streamBytesSent, stream.peerSendLimit - offset);
    }

    boolean sendBlocked() {
        return this.streamBytesSent >= this.peerSendLimit;
    }

    void sent(long bytes) {
        this.streamBytesSent += bytes;
    }

    long peerLimit() {
        return this.peerSendLimit;
    }

    long maximum() {
        return this.maximum;
    }

    void raiseMaximum(long limit) {
        this.maximum = Math.max(this.maximum, limit);
    }

    boolean raisePeerLimit(long limit) {
        boolean increased = limit > this.peerSendLimit;
        this.peerSendLimit = Math.max(this.peerSendLimit, limit);
        raiseMaximum(limit);
        return increased;
    }

    long receiveLimit() {
        return this.receiveWindow.limit();
    }

    long nextLimit() {
        return this.receiveWindow.nextLimit();
    }

    long released() {
        return this.receiveWindow.released();
    }

    void advertised(long limit) {
        this.receiveWindow.advertised(limit);
        this.flowControl.updateConnectionMaxData(this.receiveWindow.limit());
    }

    void release(QuicStreamState stream, long length) {
        stream.receiveWindow.release(length);
        this.receiveWindow.release(length);
    }

    void finish(QuicStreamState stream, long finalSize) {
        stream.receiveFinished = true;
        this.receiveWindow.release(finalSize - stream.receiveWindow.released());
    }

    long accountStreamEnd(QuicStreamState stream, long end, boolean finalSize) {
        if (stream.finalSize >= 0 && (end > stream.finalSize || finalSize && end != stream.finalSize) || finalSize && end < stream.receivedEnd) {
            return QuicErrorCode.FINAL_SIZE_ERROR;
        }
        long delta = Math.max(0, end - stream.receivedEnd);
        if (end > stream.receiveWindow.limit() || delta > this.receiveWindow.limit() - this.streamBytesReceived) {
            return QuicErrorCode.FLOW_CONTROL_ERROR;
        }
        this.streamBytesReceived += delta;
        stream.receivedEnd += delta;
        this.flowControl.onConnectionDataReceived(delta);
        if (finalSize) {
            stream.finalSize = end;
        }
        return 0;
    }
}
