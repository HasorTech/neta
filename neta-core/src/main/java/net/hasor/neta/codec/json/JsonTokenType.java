/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
/**
 * Events emitted by {@link JsonDecoder} in document order. Each {@link JsonToken}
 * carries a path rooted at {@code $}. Container and string boundary events have
 * a {@code null} value.
 */
public enum JsonTokenType {
    /**
     * Opens an object. In {@code [{"name":"Tom"}]}, the object starts at {@code $[0]}
     * before its first field.
     */
    START_OBJECT,

    /**
     * Closes an object at the same path as {@link #START_OBJECT}.
     * In {@code [{"name":"Tom"}]}, the closing brace belongs to {@code $[0]}.
     */
    END_OBJECT,

    /**
     * Opens an array. In {@code {"users":["Tom"]}}, the array starts at
     * {@code $.users} and its first element is at {@code $.users[0]}.
     */
    START_ARRAY,

    /**
     * Closes an array at the same path as {@link #START_ARRAY}.
     * In {@code {"users":["Tom"]}}, the closing bracket belongs to {@code $.users}.
     */
    END_ARRAY,

    /**
     * The decoded name of an object field. In {@code {"name":"Tom"}}, this event
     * carries {@code "name"} at {@code $.name}. The value follows at the same path.
     */
    FIELD_NAME,

    /**
     * A complete decoded string. In {@code {"name":"Tom"}}, this event carries
     * {@code "Tom"} at {@code $.name} with no separate string boundary events.
     */
    VALUE_STRING,

    /**
     * A number preserved as a {@link String}. In {@code {"price":1.20e+2}},
     * the value at {@code $.price} is {@code "1.20e+2"}, including the trailing zero and exponent.
     */
    VALUE_NUMBER,

    /**
     * The JSON literal {@code true}. In {@code {"active":true}}, the value at
     * {@code $.active} is {@link Boolean#TRUE}.
     */
    VALUE_TRUE,

    /**
     * The JSON literal {@code false}. In {@code {"active":false}}, the value at
     * {@code $.active} is {@link Boolean#FALSE}.
     */
    VALUE_FALSE,

    /**
     * An explicit JSON {@code null}. In {@code {"name":null}}, this event follows
     * {@link #FIELD_NAME} at {@code $.name}. An absent field emits no event.
     */
    VALUE_NULL,

    /**
     * Begins a string delivered in chunks. For {@code {"text":"abcdef"}},
     * {@code new JsonDecoder(4)} emits this event at {@code $.text} before the first chunk.
     */
    START_STRING,

    /**
     * One decoded chunk of a string. For {@code {"text":"abcdef"}},
     * {@code new JsonDecoder(4)} emits {@code "abcd"} then {@code "ef"} at {@code $.text}.
     */
    STRING_CONTENT,

    /**
     * Closes a chunked string. For {@code {"text":"abcdef"}}, {@code new JsonDecoder(4)}
     * emits this event at {@code $.text} after {@code "ef"}. No {@link #VALUE_STRING} follows
     * for this value.
     */
    END_STRING
}
