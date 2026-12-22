/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp.communication;
import java.util.Map;
import net.hasor.neta.codec.ai.AiMessage;

/** Agent Communication Protocol run bodies and streamed events. */
public final class AcpRunMessage extends AiMessage {
    public AcpRunMessage(Map<String, ?> fields) {
        this(null, fields);
    }

    public AcpRunMessage(String type, Map<String, ?> fields) {
        super(fields);
        validate(AcpRunModels.SCHEMA, type == null ? bodyType() : type, getFields());
    }

    private String bodyType() {
        if (getFields().isEmpty()) {
            return "PingResponse";
        }
        if (getFields().containsKey("type")) {
            return "Event";
        }
        if (getFields().containsKey("status") && getFields().containsKey("run_id")) {
            return "Run";
        }
        // The Python SDK puts run_id only in the HTTP path. The OpenAPI request also carries it in the body.
        if (getFields().containsKey("await_resume") && !getFields().containsKey("run_id")) {
            return "RunResumeBody";
        }
        if (getFields().containsKey("run_id")) {
            return "RunResumeRequest";
        }
        if (getFields().containsKey("events")) {
            return "RunEventsListResponse";
        }
        if (getFields().containsKey("agents")) {
            return "AgentsListResponse";
        }
        if (getFields().containsKey("name")) {
            return "AgentManifest";
        }
        if (getFields().containsKey("history")) {
            return "Session";
        }
        if (getFields().containsKey("code")) {
            return "Error";
        }
        return "RunCreateRequest";
    }

    public String getType() {
        return (String) get("type");
    }
}
