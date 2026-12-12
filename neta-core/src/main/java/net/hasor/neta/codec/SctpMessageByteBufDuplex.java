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
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.sctp.SctpMessage;

/** Adapts SCTP to a byte pipeline. */
public final class SctpMessageByteBufDuplex implements ProtoDuplex<SctpMessage, ByteBuf, ByteBuf, SctpMessage> {
    private final SctpMessageByteBufDecoder decoder = new SctpMessageByteBufDecoder();
    private final SctpMessageByteBufEncoder encoder = new SctpMessageByteBufEncoder();

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, boolean receive, ProtoRcvQueue<SctpMessage> inbound, ProtoSndQueue<ByteBuf> decoded, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<SctpMessage> encoded) {
        if (receive) {
            return this.decoder.onMessage(ctx, inbound, decoded);
        } else {
            return this.encoder.onMessage(ctx, outbound, encoded);
        }
    }
}
