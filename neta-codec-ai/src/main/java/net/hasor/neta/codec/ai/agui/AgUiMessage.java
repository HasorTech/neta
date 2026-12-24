/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.agui;
import java.util.Map;
import net.hasor.neta.codec.ai.AiMessage;

/** AG-UI RunAgentInput or one event. Extensions retain their original fields. */
public final class AgUiMessage extends AiMessage {
    public AgUiMessage(Map<String, ?> fields) {
        super(fields);
    }

    public String getType() {
        return get("type") instanceof String type ? type : null;
    }
}
