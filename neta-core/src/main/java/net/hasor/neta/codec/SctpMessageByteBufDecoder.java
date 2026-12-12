/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.sctp.SctpMessage;

/** Passes the SCTP payload to the byte pipeline and releases the original message. */
public final class SctpMessageByteBufDecoder implements ProtoHandler<SctpMessage, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<SctpMessage> inbound, ProtoSndQueue<ByteBuf> decoded) {
        boolean progressed = false;
        while (inbound.hasMore() && decoded.hasSlot()) {
            ByteBuf payload = inbound.peekMessage().getByteBuf().retain();
            if (!CodecHandlerUtils.offerOwnedBuffer(decoded, payload)) {
                break;
            }
            inbound.skipMessage(1);
            progressed = true;
        }
        return progressed ? ProtoStatus.Next : ProtoStatus.Stop;
    }
}
