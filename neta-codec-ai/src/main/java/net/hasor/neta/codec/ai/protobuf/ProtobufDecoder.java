/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import java.util.Objects;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.BadFrameException;

/** Decodes one complete message per buffer. Use a frame decoder first on byte streams. */
public final class ProtobufDecoder<T extends MessageLite> implements ProtoHandler<ByteBuf, T> {
    private final Parser<T> parser;

    public ProtobufDecoder(Parser<T> parser) {
        this.parser = Objects.requireNonNull(parser, "parser");
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<T> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf frame = src.peekMessage();
            if (frame != null) {
                byte[] payload = new byte[frame.readableBytes()];
                frame.getBytes(0, payload);
                try {
                    if (!dst.offerMessage(this.parser.parseFrom(payload))) {
                        break;
                    }
                } catch (InvalidProtocolBufferException e) {
                    src.skipMessage(1);
                    throw new BadFrameException("Invalid Protobuf message", e);
                }
            }
            src.skipMessage(1);
        }
        return ProtoStatus.Next;
    }
}
