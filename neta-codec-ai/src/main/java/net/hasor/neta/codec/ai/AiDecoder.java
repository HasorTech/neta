/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.CodecException;
import net.hasor.neta.codec.TooLongFrameException;
import net.hasor.neta.codec.http.sse.SseEvent;

/** Incremental reader, one instance per stream. Memory is bounded per message, not per session. */
public abstract class AiDecoder<T extends AiMessage> implements ProtoHandler<ByteBuf, T> {
    public static final int                     DEFAULT_MAX_BYTES = 8 * 1024 * 1024;
    private final       AiFraming               framing;
    private final       int                     limit;
    private             JsonObjectReader        reader            = new JsonObjectReader();
    private             int                     consumed;
    private             boolean                 discarding;
    private             Map<String, Object>     pendingLine;
    private             CompletableFuture<Void> eof;

    protected AiDecoder(AiFraming framing, int limit) {
        this.framing = Objects.requireNonNull(framing);
        if (limit <= 0) {
            throw new IllegalArgumentException("maxMessageBytes must be positive");
        }
        this.limit = limit;
    }

    protected abstract T message(Map<String, Object> fields);

    protected final int maxMessageBytes() {
        return limit;
    }

    @Override
    public final boolean onEvent(ProtoContext context, SoEvent event) {
        if (event.getData() instanceof SoInputCloseEvent end) {
            eof = end.defer();
        }
        return true;
    }

    @Override
    public final ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<T> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf input = src.peekMessage();
            try {
                while (input.readableBytes() > 0 && dst.hasSlot()) {
                    if (discarding) {
                        discard(input);
                        continue;
                    }
                    T item;
                    try {
                        item = framing == AiFraming.JSON_LINES ? readLine(input) : readObject(input);
                    } catch (CodecException failure) {
                        resetAfterFailure();
                        discarding = true;
                        discard(input);
                        report(context, failure);
                        continue;
                    }
                    if (item != null) {
                        dst.offerMessage(item);
                    }
                }
                if (input.readableBytes() == 0 && input.isLast()) {
                    finish(context);
                }
            } finally {
                // An exception from a standalone decoder must leave the following line readable.
                if (input.readableBytes() == 0) {
                    if (input.isLast()) {
                        discarding = false;
                    }
                    src.skipMessage(1);
                }
            }
        }
        if (eof != null && !src.hasMore()) {
            try {
                finish(context);
                eof.complete(null);
            } catch (RuntimeException failure) {
                eof.completeExceptionally(failure);
                throw failure;
            } finally {
                eof = null;
            }
        }
        return ProtoStatus.Next;
    }

    // Do not accumulate bytes while looking for the next LF or the last HTTP body chunk.
    private void discard(ByteBuf input) {
        if (framing == AiFraming.JSON) {
            input.skipReadableBytes(input.readableBytes());
        } else {
            while (input.readableBytes() > 0) {
                if (input.readByte() == '\n') {
                    discarding = false;
                    break;
                }
            }
        }
    }

    private void resetAfterFailure() {
        reader = new JsonObjectReader();
        pendingLine = null;
        consumed = 0;
    }

    /** Standalone calls throw. A pipeline reports one event per bad frame and stays usable. */
    private void report(ProtoContext context, CodecException failure) {
        if (context != null && context.getChannel() instanceof NetChannel channel) {
            channel.fireEvent(CodecException.class, failure);
        } else {
            throw failure;
        }
    }

    private T readObject(ByteBuf input) {
        int available = input.readableBytes();
        int length = Math.min(available, limit - consumed);
        if (length == 0) {
            throw tooLong();
        }
        var fields = reader.read(input, length, false);
        if (fields == null) {
            consumed += available - input.readableBytes();
            return null;
        }
        consumed = 0;
        return message(fields);
    }

    // Keep a complete object until LF. This rejects two objects on one line before delivering either.
    private T readLine(ByteBuf input) {
        int length = 0;
        while (length < input.readableBytes() && input.getByte(length) != '\n') {
            if (length == limit - consumed) {
                throw tooLong();
            }
            length++;
        }
        boolean end = length < input.readableBytes();
        consumed += length;
        if (pendingLine == null && length > 0) {
            int before = input.readableBytes();
            pendingLine = reader.read(input, length, false);
            length -= before - input.readableBytes();
        }
        while (length-- > 0) {
            byte b = input.readByte();
            if (b != ' ' && b != '\t' && b != '\r') {
                throw new BadFrameException("Unexpected data after JSON object");
            }
        }
        if (!end) {
            return null;
        }
        if (pendingLine == null) {
            throw new BadFrameException("Expected one JSON object per line");
        }
        // A split LF or trailing CR may follow the closing brace in a later chunk.
        reader.read(ByteBuf.EMPTY, 0, true);
        input.skipReadableBytes(1);
        var fields = pendingLine;
        pendingLine = null;
        consumed = 0;
        return message(fields);
    }

    private void finish(ProtoContext context) {
        if (discarding) {
            discarding = false;
            return;
        }
        try {
            if (framing == AiFraming.JSON_LINES && consumed > 0) {
                throw new BadFrameException("Missing final newline");
            }
            reader.read(ByteBuf.EMPTY, 0, true);
            consumed = 0;
        } catch (CodecException failure) {
            resetAfterFailure();
            report(context, failure);
        }
    }

    private TooLongFrameException tooLong() {
        return new TooLongFrameException("Message exceeds " + limit + " bytes");
    }

    /** One complete document, for example an HTTP response body or a WebSocket text message. */
    public final T decode(String json) {
        if (json.length() > limit) {
            throw tooLong();
        }
        byte[] data = json.getBytes(StandardCharsets.UTF_8);
        if (data.length > limit) {
            throw tooLong();
        }
        ByteBuf buf = ByteBuf.wrap(data);
        try {
            var fields = new JsonObjectReader().read(buf, data.length, true);
            if (fields == null) {
                throw new BadFrameException("Missing JSON object");
            }
            while (buf.readableBytes() > 0) {
                byte b = buf.readByte();
                if (b != ' ' && b != '\r' && b != '\n' && b != '\t') {
                    throw new BadFrameException("Trailing data after JSON object");
                }
            }
            return message(fields);
        } finally {
            buf.release();
        }
    }

    /** Decode an SSE data event, preserving its transport metadata separately from JSON fields. */
    public final T decode(SseEvent event) {
        T item = eventMessage(event);
        item.attach(event);
        return item;
    }

    protected T eventMessage(SseEvent event) {
        return decode(Objects.requireNonNull(event.getData(), "SSE data"));
    }

    public final ProtoHandler<SseEvent, T> sse() {
        return (context, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                SseEvent event = src.takeMessage();
                if (event.getData() != null && !event.getData().isEmpty()) {
                    try {
                        dst.offerMessage(decode(event));
                    } catch (CodecException failure) {
                        report(context, failure);
                    }
                }
            }
            return ProtoStatus.Next;
        };
    }
}
