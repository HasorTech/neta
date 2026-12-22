/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;
import net.hasor.neta.codec.http.sse.SseEvent;

/** OpenResponsesMessage encoder, using {@link AiFraming#JSON} by default. */
public final class OpenResponsesEncoder extends AiEncoder<OpenResponsesMessage> {
    public OpenResponsesEncoder() {
        this(AiFraming.JSON);
    }

    public OpenResponsesEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public OpenResponsesEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    public ByteBuf encode(OpenResponsesMessage item) {
        if (item.isDone()) {
            throw new BadFrameException("[DONE] is an SSE marker");
        }
        return super.encode(item);
    }

    @Override
    public SseEvent encodeEvent(OpenResponsesMessage item) {
        if (item.isDone()) {
            return new SseEvent("[DONE]").streamId(item.getStreamId());
        }
        if (item.getType() == null || "response.create".equals(item.getType())) {
            throw new BadFrameException("Expected an Open Responses event");
        }
        return super.encodeEvent(item);
    }
}
