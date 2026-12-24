/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import com.google.protobuf.MessageLite;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Serializes each message into a single buffer without a transport length prefix. */
public final class ProtobufEncoder<T extends MessageLite> implements ProtoHandler<T, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<T> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            T message = src.peekMessage();
            if (message != null) {
                ByteBuf frame = ByteBuf.wrap(message.toByteArray());
                if (!dst.offerMessage(frame)) {
                    frame.release();
                    break;
                }
            }
            src.skipMessage(1);
        }
        return ProtoStatus.Next;
    }
}
