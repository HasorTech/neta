/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.codec.http.*;

/** Adapt the HTTP response body to the byte stream of SseDuplex. Requests pass through unchanged. */
final class SseResponseDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private final SseDuplex            codec;
    private final boolean              server;
    private final ProtoRoutingControl  routes;
    private final ProtoQueue<ByteBuf>  bytes  = new ProtoQueue<>(1);
    private final ProtoQueue<SseEvent> events = new ProtoQueue<>(1);

    private HttpVersion            version;
    private DefaultLastHttpHeaders headers;
    private boolean                started;

    SseResponseDuplex(SseDuplex codec, boolean server, ProtoRoutingControl routes) {
        this.codec = codec;
        this.server = server;
        this.routes = routes;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) {
        if (!this.server) {
            if (isRcv) {
                this.readResponse(context, rcvUp, rcvDown);
            } else {
                while (sndUp.hasMore() && sndDown.hasSlot()) {
                    sndDown.offerMessage(sndUp.takeMessage());
                }
            }
            return ProtoStatus.Next;
        }

        if (isRcv) {
            while (rcvUp.hasMore() && rcvDown.hasSlot()) {
                HttpObject part = rcvUp.takeMessage();
                if (part instanceof HttpRequest request) {
                    this.version = request.protocolVersion();
                }
                rcvDown.offerMessage(part);
            }
            return ProtoStatus.Next;
        }

        while (sndUp.hasMore() && sndDown.hasSlot()) {
            HttpObject part = sndUp.peekMessage();
            if (!(part instanceof SseEvent event)) {
                // An application can supply its own response headers, or reject an SSE request.
                if (part instanceof LastHttpContent) {
                    this.started = false;
                } else if (part instanceof LastHttpHeaders) {
                    this.started = true;
                }
                sndDown.offerMessage(sndUp.takeMessage());
                continue;
            }

            // Leave the event queued until both the status and headers have a downstream slot.
            if (!this.started) {
                if (this.headers == null) {
                    this.headers = new DefaultLastHttpHeaders();
                    this.headers.streamId(event.streamId());
                    this.headers.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_EVENT_STREAM);
                    this.headers.setHeader(HttpHeaderNames.CACHE_CONTROL, HttpHeaderValues.NO_CACHE);
                    if (HttpVersion.HTTP_1_1.equals(this.version)) {
                        this.headers.setHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
                    }
                    sndDown.offerMessage(new DefaultHttpResponse(this.version, HttpStatus.OK).streamId(event.streamId()));
                } else {
                    sndDown.offerMessage(this.headers);
                    this.headers = null;
                    this.started = true;
                }
                continue;
            }
            this.events.offerMessage(event);
            sndUp.takeMessage(); // Ownership moved to the codec input.
            this.codec.onMessage(context, false, this.bytes, this.events, this.events, this.bytes);
            sndDown.offerMessage(new DefaultHttpContent(this.bytes.takeMessage()).streamId(event.streamId()));
        }
        return ProtoStatus.Next;
    }

    private void readResponse(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            if (!(src.peekMessage() instanceof HttpContent content)) {
                src.skipMessage(1);
                continue;
            }

            // Keep the HTTP chunk queued until its last byte is consumed, including HTTP/2 receive credit.
            boolean last = content instanceof LastHttpContent;
            if (!this.bytes.hasMore()) {
                ByteBuf input = content.content().retain();
                this.bytes.offerMessage(last ? ByteBuf.last(input) : input);
            }
            this.codec.onMessage(context, true, this.bytes, this.events, this.events, this.bytes);
            if (this.events.hasMore()) {
                dst.offerMessage(this.events.takeMessage().streamId(content.streamId()));
            }
            if (!this.bytes.hasMore()) {
                src.skipMessage(1);
                if (last) {
                    // A subsequent request must travel through the HTTP branch before its response is known.
                    this.routes.switchRoute("http");
                }
            }
        }
    }

    @Override
    public void onClose(ProtoContext context) {
        this.codec.onClose(context);
        this.bytes.clearAndRelease();
        this.events.clearAndRelease();
        if (this.headers != null) {
            this.headers.release();
            this.headers = null;
        }
    }
}
