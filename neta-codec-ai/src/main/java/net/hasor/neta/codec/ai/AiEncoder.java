/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.sse.SseEvent;

/** Encode complete messages. The caller owns the result of encode(). */
public abstract class AiEncoder<T extends AiMessage> implements ProtoHandler<T, ByteBuf> {
    private final AiFraming framing;
    private final int       limit;

    protected AiEncoder(AiFraming framing, int limit) {
        this.framing = Objects.requireNonNull(framing);
        if (limit <= 0) {
            throw new IllegalArgumentException("maxMessageBytes must be positive");
        }
        this.limit = limit;
    }

    protected java.util.Map<String, Object> fields(T message) {
        return message.getFields();
    }

    public ByteBuf encode(T message) {
        boolean line = framing == AiFraming.JSON_LINES;
        ByteBuf bytes = ByteBuf.wrap(new JsonObjectWriter(limit).write(fields(message), line));
        return line ? bytes : ByteBuf.last(bytes);
    }

    public SseEvent encodeEvent(T message) {
        String data = new String(new JsonObjectWriter(limit).write(fields(message), false), StandardCharsets.UTF_8);
        return new SseEvent(message.getEventId(), message.getEventName(), data, message.getRetry()).streamId(message.getStreamId());
    }

    public final ProtoHandler<T, SseEvent> sse() {
        return (context, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(encodeEvent(src.takeMessage()));
            }
            return ProtoStatus.Next;
        };
    }

    protected final int maxMessageBytes() {
        return limit;
    }

    @Override
    public final ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<T> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf bytes = encode(src.peekMessage());
            if (!dst.offerMessage(bytes)) {
                bytes.release();
                break;
            }
            src.skipMessage(1);
        }
        return ProtoStatus.Next;
    }
}
