/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;
import net.hasor.neta.codec.http.sse.SseEvent;

/** OpenResponsesMessage decoder, using {@link AiFraming#JSON} by default. */
public final class OpenResponsesDecoder extends AiDecoder<OpenResponsesMessage> {
    private final String bodyType;

    public OpenResponsesDecoder(String bodyType) {
        this(bodyType, AiFraming.JSON, DEFAULT_MAX_BYTES);
    }

    public OpenResponsesDecoder() {
        this(AiFraming.JSON);
    }

    public OpenResponsesDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public OpenResponsesDecoder(AiFraming framing, int maxMessageBytes) {
        this(null, framing, maxMessageBytes);
    }

    public OpenResponsesDecoder(String bodyType, AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.bodyType = bodyType;
    }

    @Override
    protected OpenResponsesMessage message(Map<String, Object> fields) {
        return new OpenResponsesMessage(bodyType, fields);
    }

    @Override
    protected OpenResponsesMessage eventMessage(SseEvent event) {
        if ("[DONE]".equals(event.getData())) {
            return OpenResponsesMessage.done();
        }
        var item = super.eventMessage(event);
        if ("response.create".equals(item.getType()) || item.getType() == null || !item.getType().equals(event.getEvent())) {
            throw new BadFrameException("SSE event does not match Open Responses type");
        }
        return item;
    }
}
