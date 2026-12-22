/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.Map;
import net.hasor.neta.codec.http.sse.SseEvent;

/** JSON object with protocol-specific accessors. Unknown extension fields survive forwarding. */
public abstract class AiMessage extends AiModel {
    private String eventId;
    private String eventName;
    private Long   retry;
    private long   streamId;

    protected AiMessage(Map<String, ?> fields) {
        super(fields);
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
}
