/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;

/** Records real incoming objects without retaining them or replacing the production handler. */
public final class HeaderOwnershipFixture implements RequestDispatchCallback, AutoCloseable {
    public final  List<HttpHeaders>            sources  = new CopyOnWriteArrayList<>();
    public final  LinkedBlockingQueue<Request> requests = new LinkedBlockingQueue<>();
    private final List<Request>                owned    = new CopyOnWriteArrayList<>();
    private final List<HttpRequest>            lines    = new CopyOnWriteArrayList<>();
    public        boolean                      rejectDispatch;
    public        boolean                      rejectContinue;

    public ProtoInitializer initializer(ServerConfig config, boolean secure) {
        return ctx -> {
            ctx.addLastDecoder("observe-source", (ProtoHandler<HttpObject, HttpObject>) (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    HttpObject item = src.takeMessage();
                    if (item instanceof HttpHeaders) {
                        this.sources.add((HttpHeaders) item);
                    }
                    if (item instanceof HttpRequest) {
                        this.lines.add((HttpRequest) item);
                    }
                    dst.offerMessage(item);
                }
                return ProtoStatus.Next;
            });
            ctx.addLastDecoder("requests", new HttpRequestHandler(secure, config, this));
        };
    }

    @Override
    public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
        Request request = new Request(line, headers, body, response);
        this.owned.add(request);
        this.requests.add(request);
        if (this.rejectDispatch) {
            throw new IllegalStateException("dispatch rejected");
        }
    }

    @Override
    public void onHttpContinue(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
        if (this.rejectContinue) {
            throw new IllegalStateException("continue scheduling rejected after dispatch");
        }
        response.run();
    }

    @Override
    public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
        throw new AssertionError("unexpected WebSocket upgrade");
    }

    @Override
    public void onConnectionOpen(NetChannel channel) {
    }

    @Override
    public void onConnectionClose(NetChannel channel) {
    }

    @Override
    public void close() {
        for (Request request : this.owned)
            request.close();

        // A scenario may end before the pipeline consumes every captured source.
        for (HttpHeaders headers : this.sources)
            headers.release();
        for (HttpRequest line : this.lines)
            line.release();
    }

    public static final class Request implements AutoCloseable {
        public final HttpRequest  line;
        public final HttpHeaders  headers;
        public final BodyChannel  body;
        public final ResponseSink response;

        private Request(HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response) {
            this.line = line;
            this.headers = headers;
            this.body = body;
            this.response = response;
        }

        @Override
        public void close() {
            this.body.close();
            this.headers.release();
            this.line.release();
        }
    }
}
