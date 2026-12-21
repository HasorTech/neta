/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.BadFrameException;
import static net.hasor.neta.codec.json.JsonTokenType.STRING_CONTENT;

/**
 * Writes complete or fragmented string tokens as UTF-8, checking structural
 * order and paths. Consecutive documents are separated by LF. Use a separate
 * instance per stream. Each STRING_CONTENT must contain complete characters.
 */
public final class JsonEncoder implements ProtoHandler<JsonToken, ByteBuf> {
    private final JsonStructure structure;
    // The source queue retains ownership of large text tokens across output stalls.
    private       int           textOffset;

    public JsonEncoder() {
        this(256);
    }

    public JsonEncoder(int maxDepth) {
        this.structure = new JsonStructure(maxDepth);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() == SoCloseEvent.INSTANCE) {
            this.structure.finish();
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<JsonToken> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            JsonToken token = src.peekMessage();
            StringBuilder text = new StringBuilder();
            try {
                this.encode(token, text);
            } catch (RuntimeException failure) {
                src.skipMessage(1);
                throw failure;
            }
            if (!text.isEmpty()) {
                ByteBuf output = ByteBuf.wrap(text.toString().getBytes(StandardCharsets.UTF_8));
                if (!dst.offerMessage(output)) {
                    output.release();
                    throw new IllegalStateException("JSON output slot lost");
                }
            }
            if (this.textOffset == 0) {
                src.skipMessage(1);
            }
        }
        return ProtoStatus.Next;
    }

    private void encode(JsonToken token, StringBuilder out) {
        JsonTokenType type = token.getType();
        if (this.textOffset == 0) {
            char separator = this.structure.advance(type, token.getValue());
            if (!this.structure.path().equals(token.getPath())) {
                throw new BadFrameException("Expected " + this.structure.path() + " but got " + token.getPath());
            }
            if (separator != 0) {
                out.append(separator);
            }
        }
        switch (type) {
            case START_OBJECT -> out.append('{');
            case END_OBJECT -> out.append('}');
            case START_ARRAY -> out.append('[');
            case END_ARRAY -> out.append(']');
            case VALUE_TRUE, VALUE_FALSE, VALUE_NUMBER -> out.append(token.getValue());
            case VALUE_NULL -> out.append("null");
            case START_STRING, END_STRING -> out.append('"');
            case FIELD_NAME, STRING_CONTENT, VALUE_STRING -> {
                String text = (String) token.getValue();
                if (type != STRING_CONTENT && this.textOffset == 0) {
                    out.append('"');
                }
                this.textOffset = JsonString.escape(text, this.textOffset, out);
                if (this.textOffset == text.length()) {
                    if (type != STRING_CONTENT) {
                        out.append('"');
                    }
                    this.textOffset = 0;
                }
            }
        }
    }
}
