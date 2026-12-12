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
import net.hasor.neta.channel.transport.udt.UdtMessage;

/** Adapts UDT in message mode to a byte pipeline. */
public final class UdtMessageByteBufDuplex implements ProtoDuplex<UdtMessage, ByteBuf, ByteBuf, UdtMessage> {
    private final UdtMessageByteBufDecoder decoder = new UdtMessageByteBufDecoder();
    private final UdtMessageByteBufEncoder encoder = new UdtMessageByteBufEncoder();

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, boolean receive, ProtoRcvQueue<UdtMessage> inbound, ProtoSndQueue<ByteBuf> decoded, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<UdtMessage> encoded) {
        if (receive) {
            return this.decoder.onMessage(ctx, inbound, decoded);
        } else {
            return this.encoder.onMessage(ctx, outbound, encoded);
        }
    }
}
