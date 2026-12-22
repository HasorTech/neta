/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiMessage;

/** A2A HTTP+JSON payload without the JSON-RPC envelope, including streamed updates. */
public final class A2aBody extends AiMessage {
    private final String type;

    public A2aBody(Map<String, ?> fields) {
        this(null, fields);
    }

    /** Pass the operation type for HTTP bodies with ambiguous shapes, such as GetTask and CancelTask. */
    public A2aBody(String type, Map<String, ?> fields) {
        super(fields);
        if (fields.containsKey("jsonrpc")) {
            throw new BadFrameException("Use A2aDecoder for JSON-RPC");
        }
        this.type = type == null ? bodyType(fields) : type;
        validate(A2aModels.SCHEMA, this.type, getFields());
    }

    public String getType() {
        return type;
    }

    private static String bodyType(Map<String, ?> fields) {
        if (fields.get("status") instanceof Number) {
            return "ProblemDetails";
        }
        if (fields.containsKey("statusUpdate") || fields.containsKey("artifactUpdate") || fields.containsKey("task")) {
            return "StreamResponse";
        }
        if (fields.containsKey("message")) {
            return "SendMessageRequest";
        }
        if (fields.containsKey("tasks")) {
            return "ListTasksResponse";
        }
        if (fields.containsKey("supportedInterfaces")) {
            return "AgentCard";
        }
        if (fields.containsKey("status") && fields.containsKey("id")) {
            return "Task";
        }
        if (fields.containsKey("configs")) {
            return "ListTaskPushNotificationConfigsResponse";
        }
        if (fields.containsKey("url")) {
            return "TaskPushNotificationConfig";
        }
        if (fields.containsKey("taskId")) {
            return fields.containsKey("id") ? "GetTaskPushNotificationConfigRequest" : "ListTaskPushNotificationConfigsRequest";
        }
        if (fields.containsKey("id")) {
            return "GetTaskRequest";
        }
        return fields.isEmpty() ? "Empty" : "ListTasksRequest";
    }
}
