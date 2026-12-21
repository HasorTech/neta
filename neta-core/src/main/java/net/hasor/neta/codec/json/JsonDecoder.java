/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import static net.hasor.neta.codec.json.JsonTokenType.*;

/**
 * Incremental UTF-8 reader. A stream may contain successive roots separated
 * by whitespace. A {@linkplain ByteBuf#isLast() final chunk} or input EOF terminates a bare number
 * and checks for unfinished input. Install one decoder per stream.
 * <p>Long values emit START_STRING, STRING_CONTENT chunks and END_STRING.
 * Sizes are in UTF-16 units. A chunk can carry one extra unit to keep a pair
 * together. Field names and numbers are bounded instead of fragmented.</p>
 */
public final class JsonDecoder implements ProtoHandler<ByteBuf, JsonToken> {
    private enum State {
        TOKEN,
        NAME,
        STRING,
        NUMBER,
        LITERAL
    }

    private final JsonStructure           structure;
    private final int                     chunkSize;
    private final int                     maxFieldLength;
    private final int                     maxNumberLength;
    private final JsonString              string = new JsonString();
    private final StringBuilder           text   = new StringBuilder();
    private       State                   state  = State.TOKEN;
    private       char                    separator;
    private       CompletableFuture<Void> eof;

    public JsonDecoder() {
        this(8192);
    }

    public JsonDecoder(int chunkSize) {
        this(chunkSize, 256, 65536, 1024);
    }

    public JsonDecoder(int chunkSize, int maxDepth, int maxFieldLength, int maxNumberLength) {
        if (chunkSize < 1 || maxFieldLength < 1 || maxNumberLength < 1) {
            throw new IllegalArgumentException("JSON limits must be positive");
        }
        this.structure = new JsonStructure(maxDepth);
        this.chunkSize = chunkSize;
        this.maxFieldLength = maxFieldLength;
        this.maxNumberLength = maxNumberLength;
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent end) {
            this.eof = end.defer();
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<JsonToken> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf input = src.peekMessage();
            try {
                while (input.readableBytes() > 0 && dst.hasSlot()) {
                    this.read(input, dst);
                }
                if (input.readableBytes() > 0) {
                    break;
                }
                if (input.isLast() && !this.finish(dst)) {
                    break;
                }
            } catch (RuntimeException failure) {
                src.skipMessage(1);
                throw failure;
            }
            src.skipMessage(1);
        }

        if (this.eof != null && !src.hasMore() && this.finish(dst)) {
            this.eof.complete(null);
            this.eof = null;
        }
        return ProtoStatus.Next;
    }

    private boolean finish(ProtoSndQueue<JsonToken> dst) {
        if (this.state == State.NUMBER) {
            if (!dst.hasSlot()) {
                return false;
            }
            this.emitText(dst, VALUE_NUMBER);
        }
        if (this.state != State.TOKEN || this.separator == ',' || this.separator == ':') {
            throw new BadFrameException("Incomplete JSON token");
        }
        this.structure.finish();
        this.separator = 0;
        return true;
    }

    private void read(ByteBuf input, ProtoSndQueue<JsonToken> dst) {
        int b = input.getByte(0) & 255;
        switch (this.state) {
            case NAME, STRING -> this.readString(input, b, dst);
            case NUMBER -> {
                if (b >= '0' && b <= '9' || b == '.' || b == 'E' || b == 'e' || b == '-' || b == '+') {
                    if (this.text.length() >= this.maxNumberLength) {
                        throw new TooLongFrameException("JSON number exceeds " + this.maxNumberLength);
                    }
                    this.text.append((char) input.readByte());
                } else {
                    // Leave the delimiter for the next token, even with a single output slot.
                    this.emitText(dst, VALUE_NUMBER);
                }
            }
            case LITERAL -> {
                String literal = switch (this.text.charAt(0)) {
                    case 't' -> "true";
                    case 'f' -> "false";
                    default -> "null";
                };
                if (b != literal.charAt(this.text.length())) {
                    throw new BadFrameException("Invalid JSON literal");
                }
                this.text.append((char) input.readByte());
                if (this.text.length() == literal.length()) {
                    this.text.setLength(0);
                    this.state = State.TOKEN;
                    this.emit(dst, switch (literal) {
                        case "true" -> VALUE_TRUE;
                        case "false" -> VALUE_FALSE;
                        default -> VALUE_NULL;
                    }, null);
                }
            }
            case TOKEN -> {
                input.skipReadableBytes(1);
                switch (b) {
                    case ' ', '\n', '\r', '\t' -> {
                        if (this.separator == 0) {
                            this.separator = '\n';
                        }
                    }
                    case ',', ':' -> {
                        if (this.separator == ',' || this.separator == ':') {
                            throw new BadFrameException("Duplicate JSON separator");
                        }
                        this.separator = (char) b;
                    }
                    case '{' -> this.emit(dst, START_OBJECT, null);
                    case '}' -> this.emit(dst, END_OBJECT, null);
                    case '[' -> this.emit(dst, START_ARRAY, null);
                    case ']' -> this.emit(dst, END_ARRAY, null);
                    case '"' -> this.state = this.structure.expectsName() ? State.NAME : State.STRING;
                    case 't', 'f', 'n' -> {
                        this.state = State.LITERAL;
                        this.text.append((char) b);
                    }
                    default -> {
                        if (b != '-' && (b < '0' || b > '9')) {
                            throw new BadFrameException("Invalid JSON byte " + b);
                        }
                        this.state = State.NUMBER;
                        this.text.append((char) b);
                    }
                }
            }
        }
    }

    private void readString(ByteBuf input, int b, ProtoSndQueue<JsonToken> dst) {
        boolean name = this.state == State.NAME;
        if (this.string.betweenCharacters()) {
            boolean streaming = this.structure.inString();
            if (!name && !streaming && this.text.length() >= this.chunkSize && b != '"') {
                this.emit(dst, START_STRING, null);
                return;
            }
            if (streaming && !this.text.isEmpty() && (this.text.length() >= this.chunkSize || b == '"')) {
                this.emit(dst, STRING_CONTENT, this.text.toString());
                this.text.setLength(0);
                return;
            }
            if (b == '"') {
                input.skipReadableBytes(1);
                if (streaming) {
                    this.state = State.TOKEN;
                    this.emit(dst, END_STRING, null);
                } else {
                    this.emitText(dst, name ? FIELD_NAME : VALUE_STRING);
                }
                return;
            }
        }
        input.skipReadableBytes(1);
        this.string.append(b, this.text);
        if (name && this.text.length() > this.maxFieldLength) {
            throw new TooLongFrameException("JSON field exceeds " + this.maxFieldLength);
        }
    }

    private void emitText(ProtoSndQueue<JsonToken> dst, JsonTokenType type) {
        this.emit(dst, type, this.text.toString());
        this.text.setLength(0);
        this.state = State.TOKEN;
    }

    private void emit(ProtoSndQueue<JsonToken> dst, JsonTokenType type, Object value) {
        char expected = this.structure.advance(type, value);
        if (expected != this.separator && !(expected == 0 && this.separator == '\n')) {
            throw new BadFrameException("Invalid separator before " + type);
        }
        this.separator = 0;
        if (!dst.offerMessage(new JsonToken(type, this.structure.path(), value))) {
            throw new IllegalStateException("JSON output slot lost");
        }
    }
}
