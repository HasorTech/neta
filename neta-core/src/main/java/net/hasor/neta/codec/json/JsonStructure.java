/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.util.regex.Pattern;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import static net.hasor.neta.codec.json.JsonTokenType.*;

/**
 * Shared grammar for the reader and writer. The path is also the container
 * stack: a field belongs to an object and an index belongs to an array.
 */
final class JsonStructure {
    private static final Pattern       NUMBER = Pattern.compile("-?(?:0|[1-9][0-9]*+)(?:\\.[0-9]++)?(?:[eE][+-]?[0-9]++)?");
    private final        int           maxDepth;
    private              JsonPath      path   = JsonPath.ROOT;
    private              JsonTokenType previous;

    JsonStructure(int maxDepth) {
        if (maxDepth < 1) {
            throw new IllegalArgumentException("maxDepth must be positive");
        }
        this.maxDepth = maxDepth;
    }

    JsonPath path() {
        return this.path;
    }

    boolean expectsName() {
        return this.previous == START_OBJECT || (this.afterValue() && this.path.isField());
    }

    boolean inString() {
        return this.previous == START_STRING || this.previous == STRING_CONTENT;
    }

    private boolean afterValue() {
        return this.previous != null && this.previous != FIELD_NAME && this.previous != START_OBJECT && this.previous != START_ARRAY && !this.inString();
    }

    /** Returns the required separator before the token. A newline separates successive roots. */
    char advance(JsonTokenType type, Object value) {
        char separator = 0;
        if (this.inString()) {
            if (type != STRING_CONTENT && type != END_STRING) {
                throw new BadFrameException("Expected string content or end");
            }
        } else if (type == STRING_CONTENT || type == END_STRING) {
            throw new BadFrameException("Unexpected string fragment");
        } else if (type == END_ARRAY || type == END_OBJECT) {
            boolean array = type == END_ARRAY;
            if (this.afterValue() && (array ? this.path.isIndex() : this.path.isField())) {
                this.path = this.path.getParent();
            } else if (this.previous != (array ? START_ARRAY : START_OBJECT)) {
                throw new BadFrameException("Unexpected " + type);
            }
        } else if (type == FIELD_NAME) {
            if (!this.expectsName()) {
                throw new BadFrameException("Unexpected field name");
            }
            if (this.previous != START_OBJECT) {
                this.path = this.path.getParent();
                separator = ',';
            }
            this.path = this.path.field((String) value);
        } else {
            separator = this.beginValue();
            if ((type == START_OBJECT || type == START_ARRAY) && this.path.getDepth() >= this.maxDepth) {
                throw new TooLongFrameException("JSON nesting exceeds " + this.maxDepth);
            }
            if (type == VALUE_NUMBER && !NUMBER.matcher((String) value).matches()) {
                throw new BadFrameException("Invalid JSON number");
            }
        }
        this.previous = type;
        return separator;
    }

    private char beginValue() {
        if (this.previous == null) {
            return 0;
        }
        if (this.previous == FIELD_NAME) {
            return ':';
        }
        if (this.previous == START_ARRAY) {
            this.path = this.path.index(0);
            return 0;
        }
        if (this.afterValue()) {
            if (this.path.isRoot()) {
                return '\n';
            }
            if (this.path.isIndex()) {
                this.path = this.path.getParent().index(Math.incrementExact(this.path.getIndex()));
                return ',';
            }
        }
        throw new BadFrameException("Expected an object field");
    }

    void finish() {
        if (this.previous != null && (!this.path.isRoot() || !this.afterValue())) {
            throw new BadFrameException("Incomplete JSON document");
        }
        this.previous = null;
    }
}
