/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A compiled, whole-path matcher. Supports $.field, ['quoted field'], [0],
 * .* for an object member and [*] for an array element. No recursive search.
 */
public final class JsonPathMatcher {
    private static final Pattern                   SEGMENT = Pattern.compile("\\.([A-Za-z_][A-Za-z0-9_]*|\\*)|\\[(0|[1-9][0-9]*|\\*)\\]|\\['((?:[^'\\\\]|\\\\['\\\\])*+)'\\]");
    private final        List<Predicate<JsonPath>> segments;

    private JsonPathMatcher(List<Predicate<JsonPath>> segments) {
        this.segments = segments;
    }

    public static JsonPathMatcher compile(String expression) {
        if (!expression.startsWith("$")) {
            throw new IllegalArgumentException("Expected $ at the start of a JSON path");
        }
        List<Predicate<JsonPath>> segments = new ArrayList<>();
        Matcher matcher = SEGMENT.matcher(expression);
        int offset = 1;
        while (offset < expression.length()) {
            if (!matcher.region(offset, expression.length()).lookingAt()) {
                throw new IllegalArgumentException("Invalid JSON path segment at " + offset);
            }
            if (matcher.group(2) != null) {
                if ("*".equals(matcher.group(2))) {
                    segments.add(JsonPath::isIndex);
                } else {
                    int index = Integer.parseInt(matcher.group(2));
                    segments.add(node -> node.getIndex() == index);
                }
            } else if ("*".equals(matcher.group(1))) {
                segments.add(JsonPath::isField);
            } else {
                String name = matcher.group(1) != null ? matcher.group(1) : matcher.group(3).replace("\\'", "'").replace("\\\\", "\\");
                segments.add(node -> name.equals(node.getName()));
            }
            offset = matcher.end();
        }
        return new JsonPathMatcher(segments);
    }

    /** Walk up the parent chain once without rendering or splitting the path. */
    public boolean matches(JsonPath path) {
        if (Objects.requireNonNull(path, "path").getDepth() != this.segments.size()) {
            return false;
        }
        for (int i = this.segments.size() - 1; i >= 0; i--) {
            if (!this.segments.get(i).test(path)) {
                return false;
            }
            path = path.getParent();
        }
        return true;
    }
}
