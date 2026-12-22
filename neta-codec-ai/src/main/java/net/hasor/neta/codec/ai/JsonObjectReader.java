/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.json.JsonDecoder;
import net.hasor.neta.codec.json.JsonToken;

/** Fold core JSON tokens into one object. Stop at its closing brace so backpressure leaves later messages upstream. */
final class JsonObjectReader {
    private final JsonDecoder           decoder = new JsonDecoder();
    private final ProtoQueue<ByteBuf>   input   = new ProtoQueue<>(1);
    private final ProtoQueue<JsonToken> tokens  = new ProtoQueue<>(1);
    private final Deque<Object>         parents = new ArrayDeque<>();
    private       StringBuilder         text;

    Map<String, Object> read(ByteBuf source, int length, boolean last) {
        ByteBuf part = source.slice(0, length);
        input.offerMessage(last ? ByteBuf.last(part) : part);
        try {
            while (input.hasMore()) {
                decoder.onMessage(null, input, tokens);
                if (tokens.hasMore()) {
                    Map<String, Object> root = accept(tokens.takeMessage());
                    if (root != null) {
                        return root;
                    }
                }
            }
            return null;
        } finally {
            source.skipReadableBytes(length - (input.hasMore() ? part.readableBytes() : 0));
            input.clearAndRelease();
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> accept(JsonToken token) {
        Object value = token.getValue();
        switch (token.getType()) {
            case FIELD_NAME -> {
                return null;
            }
            case START_OBJECT -> {
                parents.push(new LinkedHashMap<>());
                return null;
            }
            case START_ARRAY -> {
                parents.push(new ArrayList<>());
                return null;
            }
            case START_STRING -> {
                text = new StringBuilder();
                return null;
            }
            case STRING_CONTENT -> {
                text.append(value);
                return null;
            }
            case END_STRING -> {
                value = text.toString();
                text = null;
            }
            case END_OBJECT, END_ARRAY -> value = parents.pop();
            case VALUE_NUMBER -> value = number((String) value);
            default -> {
                // Complete strings, booleans and null already carry the decoded value.
            }
        }

        if (parents.isEmpty()) {
            if (value instanceof Map) {
                return (Map<String, Object>) value;
            }
            throw new BadFrameException("Expected a JSON object");
        }

        if (parents.peek() instanceof List list) {
            list.add(value);
        } else {
            Map<String, Object> object = (Map<String, Object>) parents.peek();
            String name = token.getPath().getName();
            if (object.containsKey(name)) {
                throw new BadFrameException("Duplicate JSON field " + name);
            }
            object.put(name, value);
        }
        return null;
    }

    private static Number number(String text) {
        try {
            if (text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0) {
                return new BigDecimal(text);
            }
            BigInteger integer = new BigInteger(text);
            if (integer.bitLength() < 64) {
                return integer.longValue();
            }
            return integer;
        } catch (NumberFormatException e) {
            throw new BadFrameException("Number outside supported range", e);
        }
    }
}
