/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.agui;
import java.io.IOException;
import java.util.*;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.protobuf.ProtobufSchema;

/** Translate the flat event discriminator and JSON unions to the AG-UI Event oneof. */
final class AgUiProtobuf {
    private static final ProtobufSchema PROTO = //
            ProtobufSchema.load(AgUiProtobuf.class.getResourceAsStream("/net/hasor/neta/codec/ai/ag.pb"));

    private AgUiProtobuf() {
    }

    static byte[] encode(AgUiMessage item) {
        String type = item.getType();
        if (type == null) {
            throw new BadFrameException("RunAgentInput is not an event");
        }
        Map<String, Object> data = new LinkedHashMap<>(item.getFields());
        Map<String, Object> base = new LinkedHashMap<>();
        for (String key : List.of("type", "timestamp", "rawEvent", "metadata")) {
            if (data.containsKey(key)) {
                base.put(key, data.remove(key));
            }
        }
        data.put("baseEvent", base);
        translate(type, data, true);
        return PROTO.encode("Event", Map.of(arm(type), data));
    }

    static AgUiMessage decode(byte[] payload) throws IOException {
        var envelope = PROTO.decode("Event", payload);
        if (envelope.size() != 1) {
            throw new BadFrameException("Expected an AG-UI event variant");
        }
        String name = envelope.keySet().iterator().next();
        var data = object(envelope.get(name));
        if (data.remove("baseEvent") instanceof Map<?, ?> base) {
            data.putAll(object(base));
        }
        String type = name.replaceAll("([a-z])([A-Z])", "$1_$2").toUpperCase(Locale.ROOT);
        data.putIfAbsent("type", type);
        translate(type, data, false);
        return new AgUiMessage(data);
    }

    private static String arm(String type) {
        StringBuilder name = new StringBuilder();
        boolean upper = false;
        for (char ch : type.toCharArray()) {
            if (ch == '_') {
                upper = true;
            } else {
                name.append(upper ? ch : Character.toLowerCase(ch));
                upper = false;
            }
        }
        return name.toString();
    }

    private static void translate(String type, Map<String, Object> data, boolean encode) {
        switch (type) {
            case "RUN_FINISHED", "SUBAGENT_FINISHED" -> outcome(data, encode);
            case "STATE_DELTA", "ACTIVITY_DELTA" -> {
                String key = type.equals("STATE_DELTA") ? "delta" : "patch";
                List<Object> patches = new ArrayList<>();
                for (Object item : (List<?>) data.getOrDefault(key, List.of())) {
                    var patch = object(item);
                    if (patch.get("op") instanceof String op) {
                        patch.put("op", encode ? op.toUpperCase(Locale.ROOT) : op.toLowerCase(Locale.ROOT));
                    }
                    patches.add(patch);
                }
                data.put(key, patches);
            }
            case "TOOL_CALL_RESULT" -> content(data, encode);
            case "MESSAGES_SNAPSHOT" -> messages(data, encode);
            case "RUN_STARTED" -> {
                if (data.containsKey("input")) {
                    var input = object(data.get("input"));
                    messages(input, encode);
                    data.put("input", input);
                }
            }
        }
        if (!encode) {
            dropEmpty(data, "usage");
        }
    }

    private static void outcome(Map<String, Object> data, boolean encode) {
        if (encode) {
            if (data.get("outcome") instanceof Map<?, ?> details) {
                data.put("outcome", details.get("type"));
                for (String key : List.of("pendingToolCallIds", "interrupts", "interruptIds")) {
                    if (details.containsKey(key)) {
                        data.put(key, details.get(key));
                    }
                }
            }
        } else {
            String status = (String) data.remove("outcome");
            var details = new LinkedHashMap<String, Object>();
            for (String key : List.of("pendingToolCallIds", "interrupts", "interruptIds")) {
                if (data.remove(key) instanceof List<?> items && !items.isEmpty()) {
                    details.put(key, items);
                }
            }
            if (status != null && !status.isEmpty()) {
                details.put("type", status);
                data.put("outcome", details);
            }
        }
    }

    private static void messages(Map<String, Object> data, boolean encode) {
        List<Object> messages = new ArrayList<>();
        for (Object value : (List<?>) data.getOrDefault("messages", List.of())) {
            var message = object(value);
            if ("activity".equals(message.get("role"))) {
                String src = encode ? "content" : "activityContent";
                message.put(encode ? "activityContent" : "content", message.remove(src));
            } else {
                content(message, encode);
            }
            if (!encode) {
                dropEmpty(message, "toolCalls", "contentParts");
            }
            messages.add(message);
        }
        data.put("messages", messages);
    }

    private static void content(Map<String, Object> data, boolean encode) {
        if (encode) {
            if (data.get("content") instanceof List<?> parts) {
                data.remove("content");
                data.put("contentParts", parts.stream().map(part -> variant(part, true)).toList());
            }
        } else if (data.remove("contentParts") instanceof List<?> parts) {
            boolean needsContent = !data.containsKey("role") || "user".equals(data.get("role")) || "tool".equals(data.get("role"));
            if (!parts.isEmpty() && data.containsKey("content")) {
                data.put("contentParts", parts);
                return;
            }
            if (!parts.isEmpty() || needsContent && !data.containsKey("content")) {
                data.put("content", parts.stream().map(part -> variant(part, false)).toList());
            }
        }
    }

    private static Map<String, Object> variant(Object value, boolean encode) {
        var item = object(value);
        if (encode) {
            String type = (String) item.remove("type");
            if (item.containsKey("source")) {
                item.put("source", variant(item.get("source"), true));
            }
            return Map.of(type, item);
        }
        if (item.size() != 1) {
            throw new BadFrameException("Missing content variant");
        }
        String type = item.keySet().iterator().next();
        var fields = object(item.get(type));
        fields.put("type", type);
        if (fields.containsKey("source")) {
            fields.put("source", variant(fields.get("source"), false));
        }
        return fields;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Object value) {
        if (!(value instanceof Map)) {
            throw new BadFrameException("Expected an AG-UI object");
        }
        return new LinkedHashMap<>((Map<String, Object>) value);
    }

    private static void dropEmpty(Map<String, Object> fields, String... names) {
        for (String name : names) {
            if (fields.get(name) instanceof List<?> items && items.isEmpty()) {
                fields.remove(name);
            }
        }
    }
}
