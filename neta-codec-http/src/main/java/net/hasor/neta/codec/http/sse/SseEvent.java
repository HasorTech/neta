/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.util.Objects;
import net.hasor.neta.codec.http.AbstractHttpObject;

/**
 * A UTF-8 server-sent event. An empty data string dispatches a message.
 * The optional HTTP stream ID selects the HTTP/2 partition and is never encoded as an SSE id.
 */
public final class SseEvent extends AbstractHttpObject<SseEvent> {
    private final String id;
    private final String event;
    private final String data;
    private final Long   retry;
    private final String comment;

    /** A data-only message. */
    public SseEvent(String data) {
        this(null, null, data, null);
    }

    /** Optional id, event type, message data and optional reconnection delay in milliseconds. */
    public SseEvent(String id, String event, String data, Long retry) {
        this(id, event, Objects.requireNonNull(data, "data"), retry, null);
    }

    private SseEvent(String id, String event, String data, Long retry, String comment) {
        if (id != null && (id.indexOf('\0') >= 0 || hasBreak(id))) {
            throw new IllegalArgumentException("Invalid SSE id");
        }
        if (event != null && hasBreak(event)) {
            throw new IllegalArgumentException("Invalid SSE event name");
        }
        if (retry != null && retry < 0) {
            throw new IllegalArgumentException("Negative SSE retry");
        }
        this.id = id;
        this.event = event;
        this.data = data;
        this.retry = retry;
        this.comment = comment;
    }

    private static boolean hasBreak(String value) {
        return value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0;
    }

    /** Send a heartbeat without dispatching a message at the receiver. */
    public static SseEvent comment(String text) {
        return new SseEvent(null, null, null, null, Objects.requireNonNull(text, "text"));
    }

    /** Update the last event ID or retry delay without dispatching a data event. */
    public static SseEvent control(String id, Long retry) {
        if (id == null && retry == null) {
            throw new IllegalArgumentException("Expected id or retry");
        }
        return new SseEvent(id, null, null, retry, null);
    }

    /** The most recent id on decode. An empty id clears the previous value. */
    public String getId() {
        return this.id;
    }

    /** Decoded events without an explicit type use "message". */
    public String getEvent() {
        return this.event;
    }

    public String getData() {
        return this.data;
    }

    /** The most recent valid reconnection delay in milliseconds on decode. */
    public Long getRetry() {
        return this.retry;
    }

    public String getComment() {
        return this.comment;
    }

    @Override
    protected SseEvent self() {
        return this;
    }

    @Override
    public void release() {
        // All fields are ordinary Java values.
    }
}
