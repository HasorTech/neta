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
        validate(AgUiModels.SCHEMA, fields.containsKey("type") ? "Event" : "RunAgentInput", getFields());
    }

    public String getType() {
        return (String) get("type");
    }

    public static AgUiMessage text(String messageId, String delta) {
        return new AgUiMessage(Map.of("type", "TEXT_MESSAGE_CONTENT", "messageId", messageId, "delta", delta));
    }
}
