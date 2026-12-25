/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.routing.ProtoRoutingMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.routing.*;
import net.hasor.neta.codec.http.sse.SseDecoder;
import net.hasor.neta.codec.http.sse.SseDuplex;
import net.hasor.neta.codec.http.sse.SseEvent;
import net.hasor.neta.codec.http.sse.SseHttpApplication;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import static net.hasor.neta.codec.http.routing.HttpRouteKey.*;

/**
 * Assembles HTTP/1.1 connections and HTTP/2 or HTTP/3 stream pipelines. The application
 * receives HTTP objects, SSE events or, after a successful handshake, WebSocket frames or messages. Configure HTTP/3 TLS on the QUIC transport.
 * A built initializer can be reused across connections.
 */
public final class HttpBoot {
    private HttpBoot() {
    }

    public static HttpServerBuilder server() {
        return new HttpServerBuilder();
    }

    public static HttpClientBuilder client() {
        return new HttpClientBuilder();
    }

    /** For custom HTTP/2 frame and object pipelines that need the standard stream lifecycle. */
    public static ProtoInitializer http2Streams(ProtoInitializer application) {
        Objects.requireNonNull(application);
        // A stream ID is unique only within its connection. Create the partition when that connection is configured.
        return ctx -> http2Streams(ctx, ProtoConfig.DEFAULT, application);
    }

    private static void http2Streams(ProtoBuildContext ctx, ProtoConfig queues, ProtoInitializer application) {
        ctx.nextPartition("h2-stream", queues, new Http2ObjectPartitionSelector(), p -> {
            var policy = new Http2ObjectPartitionPolicy();
            var lifecycle = p.control();
            p.policy(policy).byDefault(root -> {
                root.addLast("h2-control-lifecycle", queues, new Http2ObjectStreamManager(lifecycle, policy));
            }).byInitializer(application);
        });
    }

    /** For h2c send the upgrade request first. HTTP/2 and HTTP/3 wait for peer SETTINGS. */
    public static Future<HttpVersion> whenProtocolReady(NetChannel channel) {
        if (channel instanceof QuicChannel) {
            Http3Context h3 = channel.findProtoContext(Http3Context.class);
            if (h3 != null && h3.isClient()) {
                BasicFuture<HttpVersion> waiter = new BasicFuture<>();
                h3.whenPeerSettingsReceived().onCompleted(f -> waiter.completed(HttpVersion.HTTP_3_0)).onFailed(f -> waiter.failed(f.getCause()));
                return waiter;
            }
        }
        Ready ready = channel.findProtoContext(Ready.class);
        if (ready == null) {
            return Futures.buildFailed(new IllegalStateException("No HttpBoot client on this connection"));
        }
        // A caller timing out or cancelling must not cancel connection negotiation.
        BasicFuture<HttpVersion> waiter = new BasicFuture<>();
        ready.onCompleted(f -> waiter.completed(f.getResult())).onFailed(f -> waiter.failed(f.getCause()));
        return waiter;
    }

    private static final class Ready extends BasicFuture<HttpVersion> {
    }

    public static final class HttpClientBuilder extends Builder<HttpClientBuilder> {
        private HttpClientBuilder() {
            super(false);
        }
    }

    public static final class HttpServerBuilder extends Builder<HttpServerBuilder> {
        private HttpServerBuilder() {
            super(true);
        }
    }

    public abstract static class Builder<T extends Builder<T>> {
        private final boolean                       server;
        private       boolean                       h1;
        private       boolean                       h2;
        private       Http1Settings                 http1;
        private       Http2Settings                 http2;
        private       Http3Settings                 http3;
        private       WebSocketSettings             ws;
        private       ProtoInitializer              http;
        private       ProtoInitializer              sse;
        private       int                           maxEventBytes     = SseDecoder.DEFAULT_MAX_EVENT_BYTES;
        private       ProtoInitializer              socket;
        private final Map<String, ProtoInitializer> protocols         = new LinkedHashMap<>();
        private       HttpBodyCoding[]              compression;
        private       long                          maxDecodedBytes   = HttpBodyCodingDecoder.DEFAULT_MAX_DECODED_BYTES;
        private       int                           decodedChunkBytes = HttpBodyCodingDecoder.DEFAULT_DECODED_CHUNK_BYTES;
        private       ProtoConfig                   queues            = ProtoConfig.DEFAULT;

        private Builder(boolean server) {
            this.server = server;
        }

        @SuppressWarnings("unchecked")
        private T self() {
            return (T) this;
        }

        public T http1() {
            this.h1 = true;
            return self();
        }

        public T http1(Http1Settings settings) {
            if (this.http1 != null) {
                throw new IllegalArgumentException("Duplicate http1 settings");
            }
            this.http1 = Objects.requireNonNull(settings);
            return http1();
        }

        public T http1(Consumer<Http1Settings> configure) {
            Http1Settings settings = new Http1Settings();
            configure.accept(settings);
            return http1(settings);
        }

        public T http2() {
            this.h2 = true;
            return self();
        }

        public T http2(Http2Settings settings) {
            if (this.http2 != null) {
                throw new IllegalArgumentException("Duplicate http2 settings");
            }
            this.http2 = Objects.requireNonNull(settings);
            return http2();
        }

        public T http2(Consumer<Http2Settings> configure) {
            Http2Settings settings = Http2Settings.defaultLocalSettings(this.server);
            configure.accept(settings);
            return http2(settings);
        }

        /**
         * Enable HTTP/3 on QUIC. When combined with HTTP/1 or HTTP/2, the same
         * initializer can also be used on TCP listeners.
         */
        public T http3() {
            if (this.http3 == null) {
                this.http3 = Http3Settings.defaultLocalSettings(this.server);
            }
            return self();
        }

        public T http3(Http3Settings settings) {
            if (this.http3 != null) {
                throw new IllegalArgumentException("Duplicate http3 settings");
            }
            this.http3 = Objects.requireNonNull(settings);
            return self();
        }

        public T http3(Consumer<Http3Settings> configure) {
            Http3Settings settings = Http3Settings.defaultLocalSettings(this.server);
            configure.accept(settings);
            return http3(settings);
        }

        public T webSocket() {
            if (this.ws == null) {
                this.ws = WebSocketSettings.of(WebSocketVersion.V13);
            }
            return self();
        }

        public T webSocket(WebSocketSettings settings) {
            if (this.ws != null) {
                throw new IllegalArgumentException("Duplicate webSocket settings");
            }
            this.ws = Objects.requireNonNull(settings);
            return webSocket();
        }

        public T webSocket(Consumer<WebSocketSettings> configure) {
            WebSocketSettings settings = WebSocketSettings.of(WebSocketVersion.V13);
            configure.accept(settings);
            return webSocket(settings);
        }

        /**
         * Enable streaming HTTP body coding (off by default, no arguments enable all codings).
         * Clients advertise supported codings, servers negotiate response compression.
         * Both decode enabled inbound codings. WebSocket frames are unaffected.
         */
        public T compression(HttpBodyCoding... codings) {
            this.compression = codings.clone();
            return self();
        }

        /** Maximum cumulative output per decoding stage per HTTP body. Zero (default) disables the limit. */
        public T maxDecodedBytes(long bytes) {
            this.maxDecodedBytes = HttpBodyCodingDecoder.checkMaxDecodedBytes(bytes);
            return self();
        }

        /** Maximum decoded bytes delivered per HTTP content object (default 16 KiB). */
        public T decodedChunkBytes(int bytes) {
            this.decodedChunkBytes = HttpBodyCodingDecoder.checkDecodedChunkBytes(bytes);
            return self();
        }

        /** Bound the connection-level queues independently of each stream. */
        public T queues(ProtoConfig config) {
            this.queues = Objects.requireNonNull(config);
            return self();
        }

        /** Configure the HTTP/1 connection or each HTTP/2 or HTTP/3 request stream. */
        public T onHttp(ProtoInitializer application) {
            if (this.http != null) {
                throw new IllegalArgumentException("Duplicate http application");
            }

            this.http = Objects.requireNonNull(application);
            return self();
        }

        /**
         * Register the SSE branch and enable SSE routing. Without this callback, event streams remain ordinary HTTP.
         * Select the application after the initial headers, before forwarding any body chunks.
         * On the server, requests explicitly accepting text/event-stream retain their HTTP object stream.
         * With onHttp configured, a higher-weight alternative selects HTTP. Ties favor explicit SSE.
         * Sending the first {@link SseEvent} starts a 200 response. Send {@link LastHttpContent}
         * to finish it. Copy the request stream ID to each outgoing object for HTTP/2.
         * Clients send ordinary HTTP requests and receive events for 200 text/event-stream responses.
         * Each SSE branch uses {@link SseDuplex} for the response body only.
         * Other messages continue to onHttp, or pass through unchanged if no handler is registered.
         */
        public T onSse(ProtoInitializer application) {
            return onSse(SseDecoder.DEFAULT_MAX_EVENT_BYTES, application);
        }

        /** Enable SSE with a maximum inbound event block length in bytes. */
        public T onSse(int maxEventBytes, ProtoInitializer application) {
            if (this.sse != null) {
                throw new IllegalArgumentException("Duplicate SSE application");
            }
            if (maxEventBytes < 1) {
                throw new IllegalArgumentException("maxEventBytes must be positive");
            }
            this.sse = Objects.requireNonNull(application);
            this.maxEventBytes = maxEventBytes;
            return self();
        }

        /**
         * Default application for sessions without a matching named branch.
         * Receives frames unless WebSocketSettings.messageMode is enabled.
         */
        public T onWebSocket(ProtoInitializer application) {
            if (this.socket != null) {
                throw new IllegalArgumentException("Duplicate WebSocket application");
            }
            this.socket = Objects.requireNonNull(application);
            return self();
        }

        /**
         * Route each WebSocket session to the application for its negotiated sub-protocol.
         * Registration order determines preference unless WebSocketSettings.subProtocols overrides it.
         * Without a default application the handshake must negotiate a registered name.
         */
        public T onWebSocket(String subProtocol, ProtoInitializer application) {
            if (this.protocols.putIfAbsent(Objects.requireNonNull(subProtocol), Objects.requireNonNull(application)) != null) {
                throw new IllegalArgumentException("Duplicate WebSocket sub-protocol: " + subProtocol);
            }
            return self();
        }

        public ProtoInitializer build() {
            boolean hasWebSocket = this.socket != null || !this.protocols.isEmpty();
            boolean hasHttp = this.http != null || this.sse != null;
            if (!hasHttp && !hasWebSocket) {
                throw new IllegalStateException("Expected http, sse or webSocket application");
            }
            if (!this.server && !hasHttp && this.http1 != null && this.http1.h2c()) {
                throw new IllegalStateException("h2c requires an HTTP upgrade request");
            }
            if (this.ws != null && !hasWebSocket) {
                throw new IllegalStateException("WebSocket requires onWebSocket");
            }
            return new Pipeline(this);
        }
    }

    private static final class Pipeline implements ProtoInitializer {
        private final boolean                server;
        private final boolean                h1;
        private final boolean                h2;
        private final Http1Settings          http1Settings;
        private final Http2Settings          http2Settings;
        private final Http3ConnectionHandler http3;
        private final ProtoConfig            queues;
        private final HttpBodyCodingDuplex   compression;
        private final ProtoInitializer       http;
        private final ProtoInitializer       sse;
        private final int                    maxEventBytes;
        private final ProtoInitializer       socket;
        private final WebSocketSettings      ws;

        private Pipeline(Builder<?> builder) {
            this.server = builder.server;
            this.queues = builder.queues;
            this.compression = builder.compression == null ? null : new HttpBodyCodingDuplex(builder.maxDecodedBytes, builder.decodedChunkBytes, builder.compression);
            this.http = builder.http;
            this.sse = builder.sse;
            this.maxEventBytes = builder.maxEventBytes;
            this.http1Settings = builder.http1 == null ? new Http1Settings() : new Http1Settings(builder.http1);
            this.h1 = builder.h1 || (!builder.h2 && builder.http3 == null);
            this.h2 = builder.h2 || this.http1Settings.h2c();
            this.http2Settings = builder.http2 == null ? Http2Settings.defaultLocalSettings(this.server) : new Http2Settings(builder.http2);
            this.ws = builder.ws == null ? WebSocketSettings.of(WebSocketVersion.V13) : new WebSocketSettings(builder.ws);
            this.socket = webSocketApplication(builder);
            if (this.ws.autoHandshakeConfig() != null || !this.server && this.ws.hasHandshakeAuthorizer()) {
                throw new IllegalArgumentException("Client handshakes must be sent explicitly and authorized by the server");
            }
            if (this.server && builder.http3 != null && this.socket != null && !builder.http3.enableConnectProtocol()) {
                throw new IllegalArgumentException("HTTP/3 WebSocket requires extended CONNECT");
            }
            if (this.server && this.h2 && this.socket != null && !this.http2Settings.enableConnectProtocol()) {
                throw new IllegalArgumentException("HTTP/2 WebSocket requires extended CONNECT");
            }

            this.http3 = builder.http3 == null ? null : Http3ConnectionHandler.withDefaults(builder.http3, this::http3Stream);
        }

        private ProtoInitializer webSocketApplication(Builder<?> builder) {
            ProtoInitializer fallback = builder.socket;
            if (builder.protocols.isEmpty()) {
                return fallback;
            }

            Map<String, ProtoInitializer> branches = new LinkedHashMap<>(builder.protocols);
            if (this.ws.subProtocols().isEmpty()) {
                this.ws.subProtocols(branches.keySet().toArray(String[]::new));
            } else if (!this.ws.subProtocols().containsAll(branches.keySet()) || (fallback == null && branches.size() != this.ws.subProtocols().size())) {
                throw new IllegalArgumentException("WebSocket sub-protocols do not match the application branches");
            }

            if (fallback == null) {
                this.ws.subProtocolRequired(true);
                if (branches.size() == 1) {
                    return branches.values().iterator().next();
                }
            }

            // Branches are initialized before the handshake. Select once when this session becomes active.
            return ctx -> ctx.nextRouteAsStatic("ws-protocol", this.queues, (context, input, output) -> {
                WebSocketContext session = WebSocketUtils.readyContext(context);
                if (session == null) {
                    return null;
                }
                String name = session.subProtocol();
                return branches.containsKey(name) ? "protocol-" + name : "default";
            }, routes -> {
                branches.forEach((name, app) -> routes.branchByInitializer("protocol-" + name, app));
                if (fallback != null) {
                    routes.branchByInitializer("default", fallback);
                }
            });
        }

        @Override
        public void config(ProtoBuildContext ctx) {
            if (this.http3 != null && ctx.getChannel() instanceof QuicChannel quic) {
                if (quic.isServer() != this.server) {
                    throw new IllegalArgumentException("HTTP/3 role must match the QUIC connection");
                }
                ctx.addLast("h3", this.queues, this.http3);
                return;
            }
            if (!this.h1 && !this.h2) {
                throw new IllegalArgumentException("HTTP/3 requires a QUIC connection");
            }

            if (!this.server) {
                Ready ready = new Ready();
                ctx.rootContext(Ready.class, ready);
                ctx.getChannel().onClose(channel -> {
                    if (!ready.isDone()) {
                        ready.failed(new HttpProtocolStateException("Connection closed before HTTP was ready"));
                    }
                });
            }

            if (!this.server && this.http1Settings.h2c()) {
                clientUpgrade(ctx);
            } else if (this.h1 && this.h2) {
                protocols(ctx);
            } else if (this.h2) {
                http2(ctx, null);
            } else {
                http1(ctx, null);
            }
        }

        private void protocols(ProtoBuildContext ctx) {
            ctx.addLastDecoder("http-probe", this.queues, new HttpRouteDecoder(this.http1Settings.maxInitialLineLength(), this.http1Settings.maxHeaderSize()) {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    boolean tls = context.context(SslContext.class) != null;
                    if (tls && http1Settings.h2c()) {
                        throw new IllegalStateException("h2c requires cleartext");
                    }
                    if (tls) {
                        skipProbe();
                    } else if (!server) {
                        throw new IllegalStateException("Select a single cleartext client protocol");
                    }
                }
            });

            var probe = new HttpAggregatorRoute();
            var alpn = new Http2OverTlsRoute();
            ctx.<ByteBuf, ByteBuf>nextRouteAsStatic("protocol-detect", this.queues, (context, input, output) -> {
                if (context.context(SslContext.class) != null) {
                    return alpn.route(context, input, output);
                }

                String key = probe.route(context, input, output);
                return !this.http1Settings.h2c() && StringUtils.equals(BRANCH_H2C, key) ? BRANCH_H1 : key;
            }, routes -> {
                var control = routes.control();
                routes.branchByInitializer(BRANCH_H1, b -> http1(b, control));
                routes.branchByInitializer(BRANCH_H2, b -> http2(b, control));
                if (this.http1Settings.h2c()) {
                    // The upgrade branch hands stream 1 to H2 without waiting for the next socket read.
                    routes.branchByInitializer(BRANCH_H2C, b -> {
                        b.addLast("http-codec", this.queues, new HttpServerDuplex(this.http1Settings.maxInitialLineLength(), this.http1Settings.maxHeaderSize(), this.http1Settings.maxChunkSize()));
                        b.addLast("h2c-upgrade", this.queues, new H2CUpgradeServerDuplex(control, this.http1Settings.h2cMaxContentLength(), this::admit, this.http2Settings));
                    });
                }
            });
        }

        private HttpStatus admit(ProtoContext context, HttpRequest request, HttpHeaders headers) {
            HttpStatus expected = HttpHeaderUtils.evaluateRequestExpectation(headers);
            if (this.http1Settings.h2cUpgradePolicy() == null || expected != null && expected.code() != 100) {
                return expected;
            }

            HttpStatus result = this.http1Settings.h2cUpgradePolicy().check(context, request, headers);
            return result == null ? expected : result;
        }

        private void http1(ProtoBuildContext ctx, ProtoRoutingControl control) {
            if (this.server) {
                ctx.addLast("http-codec", this.queues, new HttpServerDuplex(this.http1Settings.maxInitialLineLength(), this.http1Settings.maxHeaderSize(), this.http1Settings.maxChunkSize()));
                if (this.http1Settings.h2c()) {
                    ctx.addLast("h2c-upgrade", this.queues, new H2CUpgradeServerDuplex(control, this.http1Settings.h2cMaxContentLength(), this::admit, this.http2Settings));
                }
            } else {
                ctx.addLast("http-codec", this.queues, new HttpClientDuplex(this.http1Settings, false));
                ctx.addLastDecoder("http-ready", this.queues, new ClientReady(false));
            }

            application(ctx, this.queues);
        }

        private void clientUpgrade(ProtoBuildContext ctx) {
            // The upgrade handler needs the downstream router's control before the router is installed.
            var routes = new ProtoRoutingDuplex<HttpObject, HttpObject>(ProtoRoutingMode.STATIC, (context, input, output) -> BRANCH_H1);
            routes.addBranch(BRANCH_H1, b -> application(b, this.queues));
            routes.addBranch(BRANCH_H2, b -> {
                b.addLast("h2c-bytes", this.queues, H2CUpgradeClientDuplex.tunnel());
                http2(b, null);
            });

            ctx.nextDuplex("http-codec", this.queues, new HttpClientDuplex(this.http1Settings, true))//
                    .nextDuplex("h2c-upgrade", this.queues, new H2CUpgradeClientDuplex(routes.getControl(), this.http2Settings, ctx.rootContext(Ready.class)))//
                    .nextDuplex("protocol-detect", this.queues, routes);
        }

        private void http2(ProtoBuildContext ctx, ProtoRoutingControl control) {
            ctx.nextDuplex("h2-frame", this.queues, new Http2FrameDuplex(this.server, this.http2Settings))//
                    .nextDuplex("h2-object", this.queues, new Http2ObjectDuplex(this.server, this.http2Settings, control));
            if (!this.server) {
                ctx.addLastDecoder("http-ready", this.queues, new ClientReady(true));
            }

            ProtoConfig stream = this.http2Settings.streamQueues();
            http2Streams(ctx, stream, b -> application(b, stream));
        }

        private void http3Stream(ProtoBuildContext ctx) {
            // Extended CONNECT is only valid on a request stream. Push streams carry HTTP only.
            if (((QuicStreamChannel) ctx.getChannel()).isBidi()) {
                application(ctx, ProtoConfig.DEFAULT);
            } else if (this.http != null || this.sse != null) {
                httpApplication(ctx, ProtoConfig.DEFAULT);
            }
        }

        private void httpApplication(ProtoBuildContext ctx, ProtoConfig queues) {
            if (this.compression != null) {
                ctx.addLast("http-body-coding", queues, this.compression);
            }
            if (this.sse == null) {
                this.http.config(ctx);
            } else {
                new SseHttpApplication(this.server, queues, this.http, this.sse, this.maxEventBytes).config(ctx);
            }
        }

        private void application(ProtoBuildContext ctx, ProtoConfig queues) {
            if (this.socket == null) {
                httpApplication(ctx, queues);
                return;
            }

            ctx.<HttpObject, HttpObject>nextRouteAsStatic("websocket-route", queues, BRANCH_H1, routes -> {
                var control = routes.control();
                routes.branchByInitializer(BRANCH_H1, b -> {
                    if (this.server) {
                        b.addLast("ws-upgrade", queues, new WebSocketServerUpgradeRouteDuplex(control, this.ws, BRANCH_SOCKET, ctx));
                    } else {
                        b.addLast("ws-upgrade", queues, new WebSocketClientUpgradeRouteDuplex(control, this.ws, BRANCH_SOCKET));
                    }
                    if (this.http != null || this.sse != null) {
                        httpApplication(b, queues);
                    } else {
                        b.addLastDecoder("ws-only", queues, new WebSocketOnly(this.server));
                    }
                });
                routes.branchByInitializer(BRANCH_SOCKET, b -> {
                    b.addLast("ws-frame", queues, new WebSocketFrameDuplex(this.ws.version(), this.ws.maxPayloadChunkLength()));
                    if (!this.ws.extensionSupports().isEmpty()) {
                        b.addLast("ws-extensions", queues, new WebSocketExtensionDuplex());
                    }
                    if (this.ws.messageMode()) {
                        b.addLast("ws-message", queues, new WebSocketMessageDuplex(this.ws.aggregateFragments(), this.ws.maxMessagePayloadLength(), this.ws.maxFramePayloadLength()));
                    }
                    this.socket.config(b);
                });
            });
        }
    }

    /** A route can be initialized long before ALPN or the h2c response selects it. */
    private record ClientReady(boolean h2) implements ProtoHandler<HttpObject, HttpObject> {

        @Override
        public void onActive(ProtoContext context) {
            Ready ready = context.rootContext(Ready.class);
            if (this.h2) {
                Http2Context connection = context.rootContext(Http2Context.class);
                connection.whenPeerSettingsReceived().onCompleted(f -> ready.completed(HttpVersion.HTTP_2_0));
                // A client waiting for peer SETTINGS has no business write to drive its preface.
                if (context.context(SslContext.class) == null) {
                    context.flush();
                }
            } else if (context.context(SslContext.class) == null || context.context(SslContext.class).isReady()) {
                ready.completed(HttpVersion.HTTP_1_1);
            }
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (!this.h2 && event.getData() instanceof SslHandshakeEvent handshake && handshake.isInitial() && handshake.isComplete()) {
                context.rootContext(Ready.class).completed(HttpVersion.HTTP_1_1);
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> source, ProtoSndQueue<HttpObject> target) {
            // 下游窗口已满时仍要让应用消费已有数据，余下消息留在原队列等待窗口恢复。
            while (source.hasMore() && target.hasSlot()) {
                target.offerMessage(source.takeMessage());
            }
            return ProtoStatus.Next;
        }
    }

    private record WebSocketOnly(boolean server) implements ProtoHandler<HttpObject, Object> {

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> source, ProtoSndQueue<Object> target) {
            while (source.hasMore()) {
                HttpObject object = source.takeMessage();
                try {
                    if (this.server && object instanceof HttpRequest request) {
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.NOT_FOUND);
                        response.streamId(request.streamId());
                        context.sendData(response);
                    } else if (!this.server && object instanceof HttpResponse response) {
                        throw new HttpProtocolStateException("WebSocket handshake failed: " + response.status());
                    }
                } finally {
                    object.release();
                }
            }
            return ProtoStatus.Next;
        }
    }
}