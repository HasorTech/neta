/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;
import net.hasor.neta.codec.http.sse.SseEvent;

public final class OpenResponsesDecoder extends AiDecoder<OpenResponsesMessage> {
    public OpenResponsesDecoder() {
        this(AiFraming.JSON);
    }

    public OpenResponsesDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public OpenResponsesDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    protected OpenResponsesMessage message(Map<String, Object> fields) {
        return new OpenResponsesMessage(fields);
    }

    @Override
    protected OpenResponsesMessage eventMessage(SseEvent event) {
        if ("[DONE]".equals(event.getData())) {
            return OpenResponsesMessage.done();
        }
        return super.eventMessage(event);
    }
}
