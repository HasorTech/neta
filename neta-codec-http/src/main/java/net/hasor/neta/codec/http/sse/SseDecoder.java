/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.TooLongFrameException;

/**
 * Incremental UTF-8 event stream reader. Only a blank line dispatches an event.
 * A {@linkplain ByteBuf#isLast() final chunk} discards an unfinished block and resets the stream.
 * Install one instance per stream. The default block limit is 1 MiB.
 */
public final class SseDecoder implements ProtoHandler<ByteBuf, SseEvent> {
    public static final int DEFAULT_MAX_EVENT_BYTES = 1024 * 1024;

    private final int                   maxEventBytes;
    private final ByteArrayOutputStream line      = new ByteArrayOutputStream();
    private final StringBuilder         data      = new StringBuilder();
    private       int                   blockBytes;
    private       boolean               firstLine = true;
    private       boolean               afterCr;
    private       String                event;
    private       String                id;
    private       Long                  retry;

    public SseDecoder() {
        this(DEFAULT_MAX_EVENT_BYTES);
    }

    public SseDecoder(int maxEventBytes) {
        if (maxEventBytes < 1) {
            throw new IllegalArgumentException("maxEventBytes must be positive");
        }
        this.maxEventBytes = maxEventBytes;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<SseEvent> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf input = src.peekMessage();
            try {
                this.decode(input, dst);
            } catch (RuntimeException failure) {
                src.skipMessage(1);
                throw failure;
            }
            if (input.readableBytes() == 0) {
                if (input.isLast()) {
                    this.reset();
                }
                src.skipMessage(1);
            }
        }
        return ProtoStatus.Next;
    }

    // CR dispatches immediately. Suppress the LF of CRLF even when it arrives in the next buffer.
    private void decode(ByteBuf input, ProtoSndQueue<SseEvent> dst) {
        while (input.readableBytes() > 0 && dst.hasSlot()) {
            int ch = input.readByte() & 255;
            boolean skipLf = this.afterCr && ch == '\n';
            this.afterCr = ch == '\r';
            if (skipLf) {
                continue;
            }
            if (ch == '\r' || ch == '\n') {
                String field = this.line.toString(StandardCharsets.UTF_8);
                this.line.reset();
                if (this.firstLine && field.startsWith("\uFEFF")) {
                    field = field.substring(1);
                }
                this.firstLine = false;
                if (field.isEmpty()) {
                    if (!this.data.isEmpty()) {
                        this.data.setLength(this.data.length() - 1);
                        String name = StringUtils.isEmpty(this.event) ? "message" : this.event;
                        SseEvent message = new SseEvent(this.id, name, this.data.toString(), this.retry);
                        if (!dst.offerMessage(message)) {
                            throw new IllegalStateException("SSE output slot lost");
                        }
                    }
                    this.data.setLength(0);
                    this.event = null;
                    this.blockBytes = 0;
                    continue;
                }
                this.field(field);
            } else {
                this.line.write(ch);
            }
            if (++this.blockBytes > this.maxEventBytes) {
                throw new TooLongFrameException("SSE block exceeds " + this.maxEventBytes + " bytes");
            }
        }
    }

    private void field(String line) {
        int colon = line.indexOf(':');
        if (colon == 0) {
            return;
        }
        String key = colon < 0 ? line : line.substring(0, colon);
        String value = colon < 0 ? "" : line.substring(colon + 1);
        if (value.startsWith(" ")) {
            value = value.substring(1);
        }
        switch (key) {
            case "data" -> this.data.append(value).append('\n');
            case "event" -> this.event = value;
            case "id" -> {
                if (value.indexOf('\0') < 0) {
                    this.id = value;
                }
            }
            case "retry" -> {
                if (!value.isEmpty() && value.chars().allMatch(c -> c >= '0' && c <= '9')) {
                    try {
                        this.retry = Long.parseLong(value);
                    } catch (NumberFormatException ignored) {
                        // An out-of-range delay cannot replace the previous usable value.
                    }
                }
            }
        }
    }

    private void reset() {
        this.line.reset();
        this.data.setLength(0);
        this.blockBytes = 0;
        this.firstLine = true;
        this.afterCr = false;
        this.event = null;
        this.id = null;
        this.retry = null;
    }
}
