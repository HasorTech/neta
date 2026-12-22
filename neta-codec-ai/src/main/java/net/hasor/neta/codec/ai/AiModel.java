/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.*;
import net.hasor.cobble.jsonschema.JsonSchema;
import net.hasor.neta.codec.BadFrameException;

/** Immutable JSON value object. Nested objects can be read through the generated protocol models. */
public abstract class AiModel {
    private final Map<String, Object> fields;

    protected AiModel(Map<String, ?> fields) {
        this.fields = copy(fields, 0);
    }

    protected AiModel(JsonSchema schema, String type, Map<String, ?> fields) {
        this(fields);
        validate(schema, type, this.fields);
    }

    /** Load a bundled model document once when its generated model class initializes. */
    public static JsonSchema loadSchema(String resource) {
        try (var in = Objects.requireNonNull(AiModel.class.getResourceAsStream(resource + ".json"), resource)) {
            return JsonSchema.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read " + resource, e);
        }
    }

    protected static void validate(JsonSchema schema, String type, Object value) {
        if (!(schema.toMap().get("$defs") instanceof Map<?, ?> definitions) || !definitions.containsKey(type)) {
            throw new IllegalArgumentException("Unknown model " + type);
        }
        var result = schema.validateAt("#/$defs/" + type, value, AiModel::checkFormat);
        if (!result.isValid()) {
            throw new BadFrameException(type + " " + result.getErrors().get(0));
        }
    }

    // JSON Schema treats formats and encodings as annotations. The wire codecs enforce them.
    private static String checkFormat(Map<String, Object> field, Object value) {
        if (!(value instanceof String text)) {
            return null;
        }
        if ("date-time".equals(field.get("format"))) {
            try {
                Instant.parse(text);
            } catch (DateTimeParseException e) {
                return "Invalid timestamp";
            }
        }
        try {
            if ("byte".equals(field.get("format")) || "base64".equals(field.get("contentEncoding"))) {
                AiBinary.fromBase64(text);
            } else if ("base64url".equals(field.get("contentEncoding"))) {
                AiBinary.fromBase64(text.replace('-', '+').replace('_', '/'));
            }
        } catch (BadFrameException e) {
            return e.getMessage();
        }
        return null;
    }

    public final <T extends AiModel> T as(java.util.function.Function<Map<String, Object>, T> model) {
        return model.apply(this.fields);
    }

    public final Map<String, Object> getFields() {
        return this.fields;
    }

    public final Object get(String field) {
        return this.fields.get(field);
    }

    private static Map<String, Object> copy(Map<?, ?> fields, int depth) {
        Map<String, Object> result = new LinkedHashMap<>();
        fields.forEach((key, value) -> {
            if (!(key instanceof String name)) {
                throw new BadFrameException("Expected JSON field name");
            }
            result.put(name, freeze(value, depth + 1));
        });
        return Collections.unmodifiableMap(result);
    }

    // A caller cannot change a validated nested value while the message waits in a send queue.
    private static Object freeze(Object value, int depth) {
        if (depth > 256) {
            throw new BadFrameException("JSON nesting exceeds 256");
        }
        if (value instanceof AiModel model) {
            return model.getFields();
        }
        if (value instanceof Map<?, ?> map) {
            return copy(map, depth);
        }
        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>(list.size());
            for (Object element : list) {
                result.add(freeze(element, depth + 1));
            }
            return Collections.unmodifiableList(result);
        }
        if (value == null || value instanceof String || value instanceof Boolean || integer(value) || value instanceof java.math.BigDecimal || value instanceof Double d && Double.isFinite(d) || value instanceof Float f && Float.isFinite(f)) {
            return value;
        }
        throw new BadFrameException("Invalid JSON value " + value.getClass());
    }

    protected final String requireText(String field) {
        return require(field, String.class);
    }

    protected final <T> T require(String field, Class<T> type) {
        if (!type.isInstance(get(field))) {
            throw new BadFrameException("Expected " + type.getSimpleName() + " for " + field);
        }
        return type.cast(get(field));
    }

    public static boolean integer(Object value) {
        return value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte || value instanceof java.math.BigInteger;
    }
}
