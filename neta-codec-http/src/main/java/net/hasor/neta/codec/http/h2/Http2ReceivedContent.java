/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.DefaultHttpContent;
import net.hasor.neta.codec.http.LastHttpContent;

/** Returns receive credit when the consumer releases or takes ownership of the payload. */
class Http2ReceivedContent extends DefaultHttpContent {
    private final Http2DecoderContent owner;
    private final Http2Stream         stream;
    private final int                 flowBytes;
    private       NetChannel          channel;

    Http2ReceivedContent(ByteBuf body, NetChannel channel, Http2DecoderContent owner, Http2Stream stream, int flowBytes) {
        super(body);
        this.channel = channel;
        this.owner = owner;
        this.stream = stream;
        this.flowBytes = flowBytes;
        this.streamId(stream.streamId());
    }

    @Override
    public ByteBuf transferContent() {
        ByteBuf content = super.transferContent();
        this.consume();
        return content;
    }

    @Override
    public void release() {
        super.release();
        this.consume();
    }

    boolean returnCredit(Http2DecoderContent receiver, ProtoContext context) {
        if (this.owner != receiver) {
            return false;
        }

        if (this.owner.returnReceiveCredit(this.stream)) {
            context.flush();
        }
        return true;
    }

    private void consume() {
        NetChannel target = this.channel;
        this.channel = null;
        if (target != null && !target.isClose() && this.flowBytes > 0) {
            if (Thread.holdsLock(target)) {
                if (this.owner.recordConsumedBytes(this.stream, this.flowBytes)) {
                    // Flush from the decoder's pipeline position once a window update is due.
                    target.fireEvent(Http2ReceivedContent.class, this);
                }
            } else {
                // A consumer must not wait for a producer holding the pipeline lock.
                this.owner.deferConsumedBytes(target, this.stream, this.flowBytes);
            }
        }
    }

    static final class Last extends Http2ReceivedContent implements LastHttpContent {
        Last(ByteBuf body, NetChannel channel, Http2DecoderContent owner, Http2Stream stream, int flowBytes) {
            super(body, channel, owner, stream, flowBytes);
        }
    }
}
