/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.routing.*;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.ServerConfig;

/**
 * Static factory for neta pipeline initializers.
 *
 * <p>Centralises all pipeline assembly logic previously scattered across
 * {@code NetaHttpServer}'s {@code createXxxInitializer()} private methods.
 * All methods return {@link ProtoInitializer} lambdas; they are stateless and
 * may be called multiple times.</p>
 *
 * <h3>Pipeline tree (plain HTTP with HTTP/2 enabled)</h3>
 * <pre>
 * [protocol-detect (HttpAggregatorRoute)]
 *   ├─ BRANCH_H1  → [HttpServerDuplexe] → [app-layer]
 *   ├─ BRANCH_H2  → [Http2FrameDuplex] → [Http2ObjectDuplex] → (per-stream) → [app-layer]
 *   └─ BRANCH_H2C → [HttpServerDuplexe] → [H2CUpgradeServerDuplex]
 *
 * [app-layer]
 *   [ws-lifecycle (WebSocketLifecycleHandler)]
 *   [server-route (typedRoutingAsDefault HTTP)]
 *     ├─ HTTP  → [ws-upgrade] → [http-handler (HttpRequestHandler)]
 *     └─ SOCKET → [ws-frame] → [ws-message] → [ws-handler (WebSocketMessageHandler)]
 * </pre>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public final class PipelineFactory {
    private static final Logger      logger              = Logger.getLogger(PipelineFactory.class);
    // Bound every connection-level queue on the HTTP/1 path up to its TCP entrance.
    private static final ProtoConfig SINGLE_RECEIVE_SLOT = new ProtoConfig();

    static {
        SINGLE_RECEIVE_SLOT.setRcvSlotSize(1);
    }

    private PipelineFactory() {
    }

    // =========================================================================
    // Application layer (shared by all protocol branches)
    // =========================================================================

    /**
     * Creates the shared application-layer pipeline that processes decoded
     * {@link net.hasor.neta.codec.http.HttpObject} streams.
     *
     * <p>The pipeline consists of:
     * <ol>
     *   <li>{@link WebSocketLifecycleHandler} — intercepts WS handshake events and
     *       surfaces application errors.</li>
     *   <li>An inner routing node that forks between HTTP and WebSocket branches.</li>
     * </ol>
     */
    private static ProtoInitializer createApplicationPipeline(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer wsAuthorizer, boolean connectionScope) {
        WebSocketHandshakeAuthorizer authorizer = wsAuthorizer != null ? wsAuthorizer : (request, reply) -> reply.reject();
        ProtoConfig relay = connectionScope ? SINGLE_RECEIVE_SLOT : ProtoConfig.DEFAULT;
        ProtoConfig bodyInput = connectionScope ? SINGLE_RECEIVE_SLOT : bodyInputConfig(config);

        return ctx -> {
            ctx.addLastEncoder("response-date", relay, new ResponseDateEncoder());
            WebSocketLifecycleHandler wsLifecycle = new WebSocketLifecycleHandler(secure, callback);
            ctx.addLast("ws-lifecycle", relay, wsLifecycle, wsLifecycle);

            // Inner routing: HTTP vs WebSocket
            final ProtoRoutingControl[] wsRoutingControlRef = new ProtoRoutingControl[1];
            ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault(HttpRouteKey.BRANCH_H1, httpCtx -> {
                // HTTP branch: optional WebSocket upgrade → streaming request handler
                WebSocketHandshakeAuthorizer checked = (request, reply) -> {
                    if (HttpsOriginAuthorization.accepts(httpCtx, secure, request)) {
                        authorizer.authorize(request, reply);
                    } else {
                        reply.reject(HttpStatus.MISDIRECTED_REQUEST);
                    }
                };
                httpCtx.addLast("ws-upgrade", relay, new WebSocketServerUpgradeRouteDuplex(wsRoutingControlRef[0], WebSocketVersion.V13, HttpRouteKey.BRANCH_SOCKET, checked));
                httpCtx.addLastDecoder("http-handler", bodyInput, new HttpRequestHandler(secure, config, callback));
            }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, socketCtx -> {
                // Bound frame accumulation and assemble complete application messages.
                socketCtx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13, config.getMaxWebSocketMessageLength()));
                socketCtx.addLast("ws-message", new WebSocketMessageDuplex(true, config.getMaxWebSocketMessageLength()));
                socketCtx.addLastDecoder("ws-handler", new WebSocketMessageHandler());
            });
            wsRoutingControlRef[0] = routing.control();
            ctx.addLast("server-route", relay, routing.build());
        };
    }

    // =========================================================================
    // HTTP/1.1 branch
    // =========================================================================

    /**
     * Creates an HTTP/1.1 branch pipeline.
     *
     * <p>Adds the HTTP server codec, then the shared application pipeline.</p>
     */
    private static ProtoInitializer createHttp1BranchPipeline(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer wsAuthorizer) {
        ProtoInitializer application = createApplicationPipeline(config, callback, secure, wsAuthorizer, true);

        return ctx -> {
            ctx.addLast("http-codec", SINGLE_RECEIVE_SLOT, new HttpServerDuplex(config.getMaxInitialLineLength(), config.getMaxHeaderSize(), config.getMaxChunkSize()));
            application.config(ctx);
        };
    }

    // =========================================================================
    // H2C upgrade branch
    // =========================================================================

    /**
     * Creates the dedicated cleartext h2c-upgrade branch.
     *
     * <p>This branch exists only for requests already classified by
     * {@link HttpAggregatorRoute} as valid {@code Upgrade: h2c} exchanges. It must
     * stop at {@link H2CUpgradeServerDuplex}; after a successful upgrade, stream 1
     * and all subsequent traffic are handled by the real HTTP/2 branch.</p>
     */
    private static ProtoInitializer createH2cUpgradeBranchPipeline(ServerConfig config, ProtoRoutingControl routingControl) {
        return ctx -> {
            int maxContentLength = config.getMaxContentLength();
            ctx.addLast("http-codec", new HttpServerDuplex(config.getMaxInitialLineLength(), config.getMaxHeaderSize(), config.getMaxChunkSize()));
            ctx.addLastEncoder("response-date", new ResponseDateEncoder());
            ctx.addLast("h2c-upgrade", new H2CUpgradeServerDuplex(routingControl, maxContentLength, (context, request, headers) -> HttpRequestAdmission.check(context, false, request, headers, maxContentLength)));
        };
    }

    // =========================================================================
    // HTTP/2 branch
    // =========================================================================

    /**
     * Creates an HTTP/2 branch pipeline.
     *
     * <p>Adds the HTTP/2 frame and object codec, then a per-stream partition where
     * each stream gets its own application pipeline. The default partition handles
     * the stream management lifecycle; each non-default (data) stream gets the full
     * application pipeline.</p>
     */
    private static ProtoInitializer createHttp2BranchPipeline(ServerConfig config, ProtoRoutingControl routingControl, ProtoInitializer application) {
        Http2Settings settings = Http2Settings.defaultLocalSettings(true).maxHeaderListSize(config.getMaxHeaderSize());
        return ctx -> ProtoHelper.standard()//
                .nextDuplex("h2-frame", new Http2FrameDuplex(true, settings))//
                .nextDuplex("h2-message", new Http2ObjectDuplex(true, settings, routingControl))//
                .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -> {
                    Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                    ProtoPartitionControl partitionControl = partition.control();
                    partition.policy(policy).byDefault(partitionCtx -> {
                        partitionCtx.addLast("h2-control-lifecycle", new Http2ObjectStreamManager(partitionControl, policy));
                    }).byInitializer(application);
                }).build().config(ctx);
    }

    // =========================================================================
    // Plain HTTP (H1 + H2 + H2C)
    // =========================================================================

    /**
     * Creates the full plain-HTTP pipeline.
     *
     * <p>When {@link ServerConfig#isHttp2Enabled()} is {@code true} the pipeline uses
     * {@code HttpAggregatorRoute} to detect the initial bytes and branches into H1,
     * H2, and H2C sub-pipelines. When HTTP/2 is disabled a plain HTTP/1.1 pipeline
     * is returned.</p>
     */
    public static ProtoInitializer createHttpPipeline(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer wsAuthorizer) {
        ProtoInitializer http1 = createHttp1BranchPipeline(config, callback, secure, wsAuthorizer);
        if (!config.isHttp2Enabled()) {
            return ctx -> {
                ctx.addLastDecoder("connection-lifecycle", SINGLE_RECEIVE_SLOT, new ConnectionLifecycleHandler(callback));
                http1.config(ctx);
                ctx.addLastDecoder("connection-input-end", new HttpInputCloseHandler());
            };
        }

        ProtoInitializer application = createApplicationPipeline(config, callback, secure, wsAuthorizer, false);
        return ctx -> {
            ctx.addLastDecoder("connection-lifecycle", SINGLE_RECEIVE_SLOT, new ConnectionLifecycleHandler(callback));
            ctx.addLastDecoder("http-probe", SINGLE_RECEIVE_SLOT, new HttpRouteDecoder(config.getMaxInitialLineLength(), config.getMaxHeaderSize()));
            ProtoHelper.standard(SINGLE_RECEIVE_SLOT).nextRouteAsStatic("protocol-detect", new HttpAggregatorRoute(), routing -> {
                ProtoRoutingControl routingControl = routing.control();
                routing.branchByInitializer(HttpRouteKey.BRANCH_H1, http1);
                routing.branchByInitializer(HttpRouteKey.BRANCH_H2, createHttp2BranchPipeline(config, routingControl, application));
                routing.branchByInitializer(HttpRouteKey.BRANCH_H2C, createH2cUpgradeBranchPipeline(config, routingControl));
            }).config(ctx);
            ctx.addLastDecoder("connection-input-end", new HttpInputCloseHandler());
        };
    }

    // =========================================================================
    // HTTPS sub-pipelines
    // =========================================================================

    /**
     * Creates the HTTP → HTTPS redirect pipeline (for plaintext connections on the
     * HTTPS port). Only the initial {@link net.hasor.neta.codec.http.HttpRequest}
     * is needed; subsequent content chunks are discarded.
     */
    private static ProtoInitializer createHttpsRedirectPipeline(ServerConfig config) {
        return ctx -> {
            ctx.addLast("http-codec", new HttpServerDuplex(config.getMaxInitialLineLength(), config.getMaxHeaderSize(), config.getMaxChunkSize()));
            ctx.addLastEncoder("response-date", new ResponseDateEncoder());
            ctx.addLastDecoder("redirect-handler", new HttpsRedirectHandler(config.getServerName()));
        };
    }

    /**
     * Creates the TLS branch pipeline used after TLS detection on the HTTPS port.
     *
     * <p>Adds {@link SslDuplex}, then routes by the negotiated ALPN protocol when
     * HTTP/2 is enabled. When HTTP/2 is disabled the pipeline falls directly into
     * HTTP/1.1 over TLS.</p>
     */
    private static ProtoInitializer createHttpsTlsBranchPipeline(ServerConfig config, RequestDispatchCallback callback, WebSocketHandshakeAuthorizer wsAuthorizer) {
        ProtoInitializer http1 = createHttp1BranchPipeline(config, callback, true, wsAuthorizer);
        ProtoInitializer application = createApplicationPipeline(config, callback, true, wsAuthorizer, false);
        return ctx -> {
            ctx.addLast("ssl", SINGLE_RECEIVE_SLOT, new SslDuplex(config.getSslConfig()));

            if (!config.isHttp2Enabled()) {
                http1.config(ctx);
                return;
            }

            // ALPN routing: h2 | http/1.1
            ProtoHelper.standard(SINGLE_RECEIVE_SLOT).nextRouteAsStatic("alpn", new Http2OverTlsRoute(), routing -> {
                ProtoRoutingControl routingControl = routing.control();
                routing.branchByInitializer(HttpRouteKey.BRANCH_H1, http1);
                routing.branchByInitializer(HttpRouteKey.BRANCH_H2, createHttp2BranchPipeline(config, routingControl, application));
            }).config(ctx);
        };
    }

    // =========================================================================
    // HTTPS ALPN (full)
    // =========================================================================

    /**
     * Creates the full HTTPS ALPN pipeline.
     *
     * <p>First detects whether the incoming connection is TLS or plaintext HTTP by
     * inspecting the first byte:
     * <ul>
     *   <li>0x14–0x17 → TLS → {@link #createHttpsTlsBranchPipeline}</li>
     *   <li>0x41–0x5A → plaintext HTTP → {@link #createHttpsRedirectPipeline}</li>
     *   <li>other → unknown protocol → connection closed</li>
     * </ul>
     */
    public static ProtoInitializer createHttpsAlpnPipeline(ServerConfig config, RequestDispatchCallback callback, WebSocketHandshakeAuthorizer wsAuthorizer) {
        return ctx -> {
            ctx.addLastDecoder("connection-lifecycle", SINGLE_RECEIVE_SLOT, new ConnectionLifecycleHandler(callback));
            ProtoHelper.standard(SINGLE_RECEIVE_SLOT).nextRouteAsStatic("tls-detect",//
                    (ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, rcvUp, sndDown) -> {
                        if (rcvUp == null) {
                            return null;
                        }

                        ByteBuf first = rcvUp.peekMessage();
                        if (first == null || first.readableBytes() <= 0) {
                            return null;
                        }

                        int b = first.getByte(0) & 0xFF;
                        if (b >= 0x14 && b <= 0x17) {
                            return "tls";
                        }
                        if (b >= 0x41 && b <= 0x5A) {
                            return "plaintext";
                        }

                        return "unknown";
                    }, routing -> {
                        routing.branchByInitializer("tls", createHttpsTlsBranchPipeline(config, callback, wsAuthorizer));
                        routing.branchByInitializer("plaintext", createHttpsRedirectPipeline(config));
                        routing.branchByInitializer("unknown", unknownCtx -> unknownCtx.addLastDecoder("close", new ProtoHandler<ByteBuf, Object>() {
                            @Override
                            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
                                if (src.hasMore()) {
                                    ByteBuf buf = src.peekMessage();
                                    int len = Math.min(buf.readableBytes(), 32);
                                    StringBuilder hex = new StringBuilder();

                                    for (int i = 0; i < len; i++) {
                                        if (i > 0) {
                                            hex.append(' ');
                                        }
                                        hex.append(String.format("%02x", buf.getByte(i) & 0xFF));
                                    }
                                    logger.warn("reject(" + context.getChannel().getChannelId() + ") unknown protocol on HTTPS port, first " + len + " bytes: [" + hex + "]");
                                }
                                context.getChannel().close();
                                return ProtoStatus.Stop;
                            }

                            @Override
                            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                                context.getChannel().close();
                                eh.clear();
                                return ProtoStatus.Stop;
                            }
                        }));
                    }).config(ctx);
            ctx.addLastDecoder("connection-input-end", new HttpInputCloseHandler());
        };
    }

    // =========================================================================
    // HTTP/3
    // =========================================================================

    private static ProtoConfig bodyInputConfig(ServerConfig config) {
        ProtoConfig input = new ProtoConfig();
        // One bounded staging budget plus a slot that lets the handler reject saturation.
        input.setRcvSlotSize((int) Math.min(Integer.MAX_VALUE, (long) config.getBodyQueueCapacity() + 1));
        return input;
    }

    /**
     * Creates the HTTP/3 over QUIC (UDP) pipeline.
     * <pre>
     * Connection: Http3ConnectionHandler
     * Request stream: Http3FrameDuplex → Http3ObjectDuplex → HttpRequestHandler
     * </pre>
     */
    static ProtoInitializer createHttp3Pipeline(ServerConfig config, RequestDispatchCallback callback) {
        Http3Settings settings = Http3Settings.defaultLocalSettings(true).maxFieldSectionSize(config.getMaxHeaderSize());
        return Http3ConnectionHandler.withDefaults(settings, request -> {
            request.addLastDecoder("h3-handler", bodyInputConfig(config), new HttpRequestHandler(true, config, callback));
        });
    }
}
