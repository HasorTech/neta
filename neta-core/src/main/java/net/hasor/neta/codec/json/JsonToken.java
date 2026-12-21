/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.util.Objects;

/**
 * One immutable JSON event. Numbers keep their original spelling as a String
 * (including exponent and trailing zeros). Boolean values are Boolean objects.
 * A field and its value have the same path, as do all parts of a long string.
 */
public final class JsonToken {
    private final JsonTokenType type;
    private final JsonPath      path;
    private final Object        value;

    public JsonToken(JsonTokenType type, JsonPath path) {
        this(type, path, null);
    }

    public JsonToken(JsonTokenType type, JsonPath path, Object value) {
        this.type = Objects.requireNonNull(type, "type");
        this.path = Objects.requireNonNull(path, "path");
        this.value = switch (type) {
            case FIELD_NAME, STRING_CONTENT, VALUE_STRING -> (String) Objects.requireNonNull(value, "text");
            case VALUE_NUMBER -> Objects.requireNonNull(value, "number").toString();
            case VALUE_FALSE, VALUE_TRUE -> {
                boolean expected = type == JsonTokenType.VALUE_TRUE;
                if (value != null && !Boolean.valueOf(expected).equals(value)) {
                    throw new IllegalArgumentException("Invalid boolean for " + type);
                }
                yield expected;
            }
            default -> {
                if (value != null) {
                    throw new IllegalArgumentException("Unexpected value for " + type);
                }
                yield null;
            }
        };
    }

    public JsonTokenType getType() {
        return this.type;
    }

    public JsonPath getPath() {
        return this.path;
    }

    public Object getValue() {
        return this.value;
    }
}
