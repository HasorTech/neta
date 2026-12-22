/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import net.hasor.neta.codec.json.JsonEncoder;
import net.hasor.neta.codec.json.JsonPath;
import net.hasor.neta.codec.json.JsonToken;
import net.hasor.neta.codec.json.JsonTokenType;
import static net.hasor.neta.codec.json.JsonTokenType.*;

/** Feed the same path-aware grammar used by JsonDuplex, including escaping and depth checks. */
final class JsonObjectWriter {
    private final JsonEncoder           encoder = new JsonEncoder();
    private final ProtoQueue<JsonToken> tokens  = new ProtoQueue<>(1);
    private final ProtoQueue<ByteBuf>   output  = new ProtoQueue<>(1);
    private final ByteArrayOutputStream bytes   = new ByteArrayOutputStream();
    private final int                   limit;

    JsonObjectWriter(int limit) {
        this.limit = limit;
    }

    byte[] write(Map<String, Object> fields, boolean line) {
        writeValue(JsonPath.ROOT, fields);
        if (line) {
            bytes.write('\n');
        }
        return bytes.toByteArray();
    }

    private void writeValue(JsonPath path, Object value) {
        if (value instanceof Map<?, ?> map) {
            emit(START_OBJECT, path, null);
            for (var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    throw new BadFrameException("JSON field names must be strings");
                }
                var field = path.field(name);
                emit(FIELD_NAME, field, name);
                writeValue(field, entry.getValue());
            }
            emit(END_OBJECT, path, null);
        } else if (value instanceof List<?> list) {
            emit(START_ARRAY, path, null);
            int index = 0;
            for (Object item : list) {
                writeValue(path.index(index++), item);
            }
            emit(END_ARRAY, path, null);
        } else if (value instanceof String) {
            emit(VALUE_STRING, path, value);
        } else if (value instanceof Number) {
            emit(VALUE_NUMBER, path, value);
        } else if (value instanceof Boolean flag) {
            emit(flag ? VALUE_TRUE : VALUE_FALSE, path, flag);
        } else if (value == null) {
            emit(VALUE_NULL, path, null);
        } else {
            throw new BadFrameException("Unsupported JSON value " + value.getClass());
        }
    }

    private void emit(JsonTokenType type, JsonPath path, Object value) {
        tokens.offerMessage(new JsonToken(type, path, value));
        while (tokens.hasMore()) {
            encoder.onMessage(null, tokens, output);
            ByteBuf chunk = output.takeMessage();
            try {
                if (chunk.readableBytes() > limit - bytes.size()) {
                    throw new TooLongFrameException("Message exceeds " + limit + " bytes");
                }
                byte[] data = new byte[chunk.readableBytes()];
                chunk.readBytes(data);
                bytes.writeBytes(data);
            } finally {
                chunk.release();
            }
        }
    }
}
