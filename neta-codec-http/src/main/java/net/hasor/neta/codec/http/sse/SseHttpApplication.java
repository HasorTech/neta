/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.util.ArrayDeque;
import java.util.ArrayList;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.function.Release;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingMode;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpMediaType;
import net.hasor.neta.codec.http.headers.HttpNegotiation;
import static net.hasor.neta.codec.http.HttpHeaderNames.ACCEPT;
import static net.hasor.neta.codec.http.HttpHeaderNames.CONTENT_TYPE;
import static net.hasor.neta.codec.http.HttpHeaderValues.TEXT_EVENT_STREAM;

/** HTTP object routing used by {@link HttpBoot.Builder#onSse(ProtoInitializer)}. */
public final class SseHttpApplication implements ProtoInitializer {
    private final boolean          server;
    private final ProtoConfig      queues;
    private final ProtoInitializer http;
    private final ProtoInitializer sse;
    private final int              maxEventBytes;

    public SseHttpApplication(boolean server, ProtoConfig queues, ProtoInitializer http, ProtoInitializer sse, int maxEventBytes) {
        this.server = server;
        this.queues = queues;
        this.http = http;
        this.sse = sse;
        this.maxEventBytes = maxEventBytes;
    }

    @Override
    public void config(ProtoBuildContext ctx) {
        // A header section is one routing unit even when the HTTP decoder has a single output slot.
        var selector = new Selector();
        ctx.addLastDecoder("sse-headers", this.queues, selector);
        var routes = new ProtoRoutingDuplex<Object, HttpObject>(ProtoRoutingMode.REALTIME, (context, src, dst) -> selector.route(src.peekMessage()));
        ProtoHandler<Object, HttpObject> unpack = SseHttpApplication::unpack;
        routes.addBranch("http", branch -> {
            branch.addLastDecoder("http-parts", this.queues, unpack);
            if (this.http != null) {
                this.http.config(branch);
            }
        });
        routes.addBranch("sse", branch -> {
            branch.addLastDecoder("sse-parts", this.queues, unpack);
            var codec = new SseDuplex(this.maxEventBytes);
            branch.addLast("sse-codec", this.queues, new SseResponseDuplex(codec, this.server, routes.getControl()));
            this.sse.config(branch);
        });
        // Clients send their request before there is a Content-Type to select a branch.
        routes.getControl().switchRoute("http");
        ctx.addLast("sse-route", this.queues, routes);
    }

    private static final class Head implements Release {
        private final ArrayDeque<HttpObject> parts = new ArrayDeque<>();

        @Override
        public void release() {
            while (!this.parts.isEmpty()) {
                this.parts.removeFirst().release();
            }
        }
    }

    private static ProtoStatus unpack(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<HttpObject> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            if (src.peekMessage() instanceof Head head) {
                dst.offerMessage(head.parts.removeFirst());
                if (head.parts.isEmpty()) {
                    src.skipMessage(1);
                }
            } else {
                dst.offerMessage((HttpObject) src.takeMessage());
            }
        }
        return ProtoStatus.Next;
    }

    private final class Selector implements ProtoHandler<HttpObject, Object> {
        private Head   pending;
        private String branch = "http";

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
            while (src.hasMore() && dst.hasSlot()) {
                HttpObject part = src.takeMessage();
                if (part instanceof HttpRequest || part instanceof HttpResponse) {
                    this.pending = new Head();
                }
                if (this.pending == null) {
                    dst.offerMessage(part);
                    continue;
                }

                this.pending.parts.add(part);
                if (part instanceof LastHttpHeaders || part.isBad()) {
                    dst.offerMessage(this.pending);
                    this.pending = null;
                }
            }
            return ProtoStatus.Next;
        }

        private String route(Object part) {
            if (part == null) {
                return null;
            }
            if (part instanceof Head head) {
                this.branch = this.isEventStream(head) ? "sse" : "http";
            }
            return this.branch;
        }

        private boolean isEventStream(Head head) {
            HttpObject first = head.parts.getFirst();
            if (first.isBad() || head.parts.getLast().isBad()) {
                return false;
            }
            if (first instanceof HttpResponse response && response.status().code() != 200) {
                return false;
            }
            if (first instanceof HttpRequest request && HttpMethod.HEAD.equals(request.method())) {
                return false;
            }
            if (server) {
                // Multiple field lines, even across header fragments, form a single preference list.
                var accept = new ArrayList<String>();
                for (HttpObject part : head.parts) {
                    if (part instanceof HttpHeaders headers) {
                        accept.addAll(headers.getValues(ACCEPT));
                    }
                }
                if (accept.isEmpty()) {
                    return false;
                }
                var preferences = HttpNegotiation.parse(accept);
                return http == null ? preferences.explicitQuality(TEXT_EVENT_STREAM) > 0 : preferences.prefersExplicit(TEXT_EVENT_STREAM);
            }

            for (HttpObject part : head.parts) {
                if (part instanceof HttpHeaders headers) {
                    String type = HttpMediaType.baseType(headers.getString(CONTENT_TYPE));
                    if (StringUtils.equalsIgnoreCase(TEXT_EVENT_STREAM, type)) {
                        return true;
                    }
                }
            }
            return false;
        }

        @Override
        public void onClose(ProtoContext context) {
            if (this.pending != null) {
                this.pending.release();
                this.pending = null;
            }
        }
    }
}
