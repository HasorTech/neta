/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiMessage;

/** Creation request, response, error, streaming event or the optional SSE end marker. */
public final class OpenResponsesMessage extends AiMessage {
    private static final Map<?, ?> EVENTS = (Map<?, ?>) OpenResponsesModels.SCHEMA.toMap().get("x-events");
    private final        boolean   done;

    public OpenResponsesMessage(Map<String, ?> fields) {
        this(null, fields);
    }

    /** Select an explicit HTTP body contract when the endpoint determines its meaning, e.g. compaction. */
    public OpenResponsesMessage(String bodyType, Map<String, ?> fields) {
        super(fields);
        this.done = false;
        String schema = bodyType == null ? bodyType() : bodyType;
        validate(OpenResponsesModels.SCHEMA, schema, getFields());
    }

    private String bodyType() {
        if (getFields().containsKey("object")) {
            return "response.compaction".equals(get("object")) ? "CompactResource" : "ResponseResource";
        }
        if (getFields().containsKey("type")) {
            String type = requireText("type");
            if ("error".equals(type)) {
                return getFields().containsKey("status") ? "WebSocketErrorEvent" : "ErrorStreamingEvent";
            }
            String schema = (String) EVENTS.get(type);
            if (schema != null) {
                return schema;
            }
            // Provider-specific streaming events retain their fields and still need an ordinal.
            if (!type.contains(":") || !integer(get("sequence_number"))) {
                throw new BadFrameException("Unknown Open Responses event");
            }
            return "ExtensionEvent";
        }
        if (getFields().containsKey("error")) {
            return "HttpError";
        }
        return "CreateResponseBody";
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
        return (String) get("type");
    }

    @Override
    public String getEventName() {
        return getType();
    }
}
