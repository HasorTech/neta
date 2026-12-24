/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import java.util.Map;
import net.hasor.neta.codec.ai.AiMessage;

/** Creation request, response, error, streaming event or the optional SSE end marker. */
public final class OpenResponsesMessage extends AiMessage {
    private final boolean done;

    public OpenResponsesMessage(Map<String, ?> fields) {
        super(fields, fields.get("type") instanceof String type ? type : null);
        this.done = false;
    }

    private OpenResponsesMessage() {
        super(Map.of());
        this.done = true;
    }

    public static OpenResponsesMessage done() {
        return new OpenResponsesMessage();
    }

    public boolean isDone() {
        return this.done;
    }

    public String getType() {
        return get("type") instanceof String type ? type : null;
    }
}
