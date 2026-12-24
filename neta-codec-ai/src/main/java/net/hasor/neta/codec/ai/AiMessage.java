/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.*;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.http.sse.SseEvent;

/** JSON object with protocol-specific accessors. Unknown extension fields survive forwarding. */
public abstract class AiMessage {
    private final Map<String, Object> fields;
    private       String              eventId;
    private       String              eventName;
    private       Long                retry;
    private       long                streamId;

    protected AiMessage(Map<String, ?> fields) {
        this(fields, null);
    }

    protected AiMessage(Map<String, ?> fields, String eventName) {
        this.fields = copy(fields, 0);
        this.eventName = eventName;
    }

    public final Map<String, Object> getFields() {
        return this.fields;
    }

    public final Object get(String field) {
        return this.fields.get(field);
    }

    public final String getEventId() {
        return this.eventId;
    }

    public final Long getRetry() {
        return this.retry;
    }

    public final long getStreamId() {
        return this.streamId;
    }

    public String getEventName() {
        return this.eventName;
    }

    final void attach(SseEvent event) {
        this.eventId = event.getId();
        this.eventName = event.getEvent();
        this.retry = event.getRetry();
        this.streamId = event.streamId();
    }

    private static Map<String, Object> copy(Map<?, ?> fields, int depth) {
        Map<String, Object> result = new LinkedHashMap<>();
        fields.forEach((key, value) -> {
            if (!(key instanceof String name)) {
                throw new BadFrameException("Expected JSON field name");
            }
            result.put(name, freeze(value, depth + 1));
        });
        return Collections.unmodifiableMap(result);
    }

    // A caller cannot change a nested value while the message waits in a send queue.
    private static Object freeze(Object value, int depth) {
        if (depth > 256) {
            throw new BadFrameException("JSON nesting exceeds 256");
        }
        if (value instanceof AiMessage message) {
            return message.getFields();
        }
        if (value instanceof Map<?, ?> map) {
            return copy(map, depth);
        }
        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>(list.size());
            for (Object element : list) {
                result.add(freeze(element, depth + 1));
            }
            return Collections.unmodifiableList(result);
        }
        if (value == null || value instanceof String || value instanceof Boolean || integer(value) || value instanceof java.math.BigDecimal || value instanceof Double d && Double.isFinite(d) || value instanceof Float f && Float.isFinite(f)) {
            return value;
        }
        throw new BadFrameException("Invalid JSON value " + value.getClass());
    }

    private static boolean integer(Object value) {
        return value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte || value instanceof java.math.BigInteger;
    }
}
