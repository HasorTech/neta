/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.sctp.SctpMessage;

/** Wraps outbound bytes as SCTP messages using ordered sends on stream 0 with payload protocol ID 0. */
public final class SctpMessageByteBufEncoder implements ProtoHandler<ByteBuf, SctpMessage> {
    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<SctpMessage> encoded) {
        boolean progressed = false;
        while (outbound.hasMore() && encoded.hasSlot()) {
            SctpMessage message = SctpMessage.of(MessageInfo.createOutgoing(null, 0), outbound.peekMessage());
            if (!encoded.offerMessage(message)) {
                break;
            }

            // The message now owns the bytes previously held by the source queue.
            outbound.takeMessage();
            progressed = true;
        }

        // An empty flush must reach the next node even when its queue is full.
        return progressed || !outbound.hasMore() ? ProtoStatus.Next : ProtoStatus.Stop;
    }
}
