/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Encodes one UTF-8 event block per message, terminated by an empty line. */
public final class SseEncoder implements ProtoHandler<SseEvent, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<SseEvent> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            ByteBuf bytes = encode(src.peekMessage());
            if (!dst.offerMessage(bytes)) {
                bytes.release();
                break;
            }
            src.skipMessage(1);
        }
        return ProtoStatus.Next;
    }

    /** Encode one complete block without HTTP framing. The caller owns the returned buffer. */
    public static ByteBuf encode(SseEvent event) {
        StringBuilder out = new StringBuilder();
        if (event.getComment() != null) {
            lines(out, ": ", event.getComment());
        }
        if (event.getId() != null) {
            out.append("id: ").append(event.getId()).append('\n');
        }
        if (event.getEvent() != null) {
            out.append("event: ").append(event.getEvent()).append('\n');
        }
        if (event.getRetry() != null) {
            out.append("retry: ").append(event.getRetry()).append('\n');
        }
        if (event.getData() != null) {
            lines(out, "data: ", event.getData());
        }
        return ByteBuf.wrap(out.append('\n').toString().getBytes(StandardCharsets.UTF_8));
    }

    // Prefix every line, including a trailing empty line, so payload text cannot inject fields.
    private static void lines(StringBuilder out, String prefix, String text) {
        out.append(prefix);
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '\r' || ch == '\n') {
                if (ch == '\r' && i + 1 < text.length() && text.charAt(i + 1) == '\n') {
                    i++;
                }
                out.append('\n').append(prefix);
            } else {
                out.append(ch);
            }
        }
        out.append('\n');
    }
}
