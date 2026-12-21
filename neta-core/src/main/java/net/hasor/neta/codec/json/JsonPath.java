/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable location shared by tokens. Depth counts segments, and get(0)
 * returns the first segment below the root. A numeric field is never an index.
 */
public final class JsonPath {
    public static final  JsonPath ROOT   = new JsonPath(null, null, -1);
    private static final Pattern  SIMPLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private final JsonPath parent;
    private final String   name;
    private final int      index;
    private final int      depth;

    private JsonPath(JsonPath parent, String name, int index) {
        this.parent = parent;
        this.name = name;
        this.index = index;
        this.depth = parent == null ? 0 : parent.depth + 1;
    }

    public JsonPath field(String name) {
        return new JsonPath(this, Objects.requireNonNull(name, "name"), -1);
    }

    public JsonPath index(int index) {
        if (index < 0) {
            throw new IllegalArgumentException("Negative array index");
        }
        return new JsonPath(this, null, index);
    }

    public JsonPath getParent() {
        return this.parent;
    }

    public JsonPath get(int depth) {
        Objects.checkIndex(depth, this.depth);
        JsonPath node = this;
        while (node.depth > depth + 1) {
            node = node.parent;
        }
        return node;
    }

    public int getDepth() {
        return this.depth;
    }

    public boolean isRoot() {
        return this.parent == null;
    }

    public boolean isField() {
        return this.name != null;
    }

    public boolean isIndex() {
        return this.index >= 0;
    }

    /** Field name, or null for an index or the root. */
    public String getName() {
        return this.name;
    }

    /** Zero-based array index, or -1 for a field or the root. */
    public int getIndex() {
        return this.index;
    }

    /** For repeated matches compile the expression once with {@link JsonPathMatcher#compile}. */
    public boolean matches(String expression) {
        return JsonPathMatcher.compile(expression).matches(this);
    }

    /** RFC 6901. A pointer alone does not preserve the distinction between field and index. */
    public String toPointer() {
        return this.format(true);
    }

    @Override
    public String toString() {
        return this.format(false);
    }

    private String format(boolean pointer) {
        JsonPath[] segments = new JsonPath[this.depth];
        for (JsonPath node = this; !node.isRoot(); node = node.parent) {
            segments[node.depth - 1] = node;
        }
        StringBuilder text = new StringBuilder(pointer ? "" : "$");
        for (JsonPath node : segments) {
            if (pointer) {
                text.append('/');
                if (node.isIndex()) {
                    text.append(node.index);
                } else {
                    text.append(node.name.replace("~", "~0").replace("/", "~1"));
                }
            } else if (node.isIndex()) {
                text.append('[').append(node.index).append(']');
            } else if (SIMPLE.matcher(node.name).matches()) {
                text.append('.').append(node.name);
            } else {
                text.append("['").append(node.name.replace("\\", "\\\\").replace("'", "\\'")).append("']");
            }
        }
        return text.toString();
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof JsonPath other) || this.depth != other.depth) {
            return false;
        }
        for (JsonPath node = this; node != other; node = node.parent) {
            if (node.index != other.index || !Objects.equals(node.name, other.name)) {
                return false;
            }
            other = other.parent;
        }
        return true;
    }

    @Override
    public int hashCode() {
        int hash = 1;
        for (JsonPath node = this; !node.isRoot(); node = node.parent) {
            hash = 31 * hash + (node.isField() ? node.name.hashCode() : ~node.index);
        }
        return hash;
    }
}
