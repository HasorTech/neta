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
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpStatus;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.nhttp.server.ServerConfig;

/** nHTTP connections use HttpBoot for TCP protocols and an independent QUIC listener for HTTP/3. */
public final class PipelineFactory {
    private static final Logger      logger              = Logger.getLogger(PipelineFactory.class);
    // Bound every connection-level queue on the HTTP/1 path up to its TCP entrance.
    private static final ProtoConfig SINGLE_RECEIVE_SLOT = new ProtoConfig();

    static {
        SINGLE_RECEIVE_SLOT.setRcvSlotSize(1);
    }

    private PipelineFactory() {
    }

    /** Keep nHTTP lifecycle, request admission and origin checks inside the application. */
    private static ProtoInitializer application(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer authorizer) {
        return ctx -> {
            boolean connection = PartitionKey.findKey(ctx) == null;
            ProtoConfig relay = connection ? SINGLE_RECEIVE_SLOT : ProtoConfig.DEFAULT;
            ProtoConfig body = connection ? SINGLE_RECEIVE_SLOT : bodyInputConfig(config);
            ctx.addLastEncoder("response-date", relay, new ResponseDateEncoder());
            var lifecycle = new WebSocketLifecycleHandler(secure, callback);
            ctx.addLast("ws-lifecycle", relay, lifecycle, lifecycle);

            var routes = ProtoHelper.typedRoutingAsStatic((context, input, output) -> HttpRouteKey.BRANCH_H1);
            var control = routes.control();
            routes.branchByInitializer(HttpRouteKey.BRANCH_H1, http -> {
                WebSocketHandshakeAuthorizer checked = (scope, request, reply) -> {
                    if (!HttpsOriginAuthorization.accepts(http, secure, request)) {
                        reply.reject(HttpStatus.MISDIRECTED_REQUEST);
                    } else if (authorizer == null) {
                        reply.reject();
                    } else {
                        authorizer.authorize(ctx, request, reply);
                    }
                };
                http.addLast("ws-upgrade", relay, new WebSocketServerUpgradeRouteDuplex(control, WebSocketVersion.V13, HttpRouteKey.BRANCH_SOCKET, checked));
                http.addLastDecoder("http-handler", body, new HttpRequestHandler(secure, config, callback));
            });
            routes.branchByInitializer(HttpRouteKey.BRANCH_SOCKET, socket -> {
                int limit = config.getMaxWebSocketMessageLength();
                socket.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13, limit));
                socket.addLast("ws-message", new WebSocketMessageDuplex(true, limit));
                socket.addLastDecoder("ws-handler", new WebSocketMessageHandler());
            });
            ctx.addLast("server-route", relay, routes.build());
        };
    }

    private static HttpBoot.HttpServerBuilder server(ServerConfig config, boolean upgrade) {
        return HttpBoot.server().queues(SINGLE_RECEIVE_SLOT).http1(settings -> {
            settings.maxInitialLineLength(config.getMaxInitialLineLength()).maxHeaderSize(config.getMaxHeaderSize()).maxChunkSize(config.getMaxChunkSize());
            if (upgrade) {
                int limit = config.getMaxContentLength();
                settings.h2c(true).h2cMaxContentLength(limit > 0 ? limit : Integer.MAX_VALUE);
                settings.h2cUpgradePolicy((ctx, request, headers) -> HttpRequestAdmission.check(ctx, false, request, headers, limit));
            }
        });
    }

    private static ProtoInitializer protocols(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer authorizer) {
        var boot = server(config, config.isHttp2Enabled() && !secure);
        if (config.isHttp2Enabled()) {
            boot.http2(settings -> settings.maxHeaderListSize(config.getMaxHeaderSize()));
        }
        var pipeline = boot.onHttp(application(config, callback, secure, authorizer)).build();
        return ctx -> {
            if (secure) {
                ctx.addLast("ssl", SINGLE_RECEIVE_SLOT, new SslDuplex(config.getSslConfig()));
            }
            pipeline.config(ctx);
        };
    }

    public static ProtoInitializer createHttpPipeline(ServerConfig config, RequestDispatchCallback callback, boolean secure, WebSocketHandshakeAuthorizer wsAuthorizer) {
        ProtoInitializer pipeline = protocols(config, callback, secure, wsAuthorizer);
        return ctx -> {
            ctx.addLastDecoder("connection-lifecycle", SINGLE_RECEIVE_SLOT, new ConnectionLifecycleHandler(callback));
            pipeline.config(ctx);
            ctx.addLastDecoder("connection-input-end", new HttpInputCloseHandler());
        };
    }

    private static ProtoInitializer createHttpsRedirectPipeline(ServerConfig config) {
        return server(config, false).onHttp(ctx -> {
            ctx.addLastEncoder("response-date", new ResponseDateEncoder());
            ctx.addLastDecoder("redirect-handler", new HttpsRedirectHandler(config.getServerName()));
        }).build();
    }

    /**
     * Creates the full HTTPS ALPN pipeline.
     *
     * <p>First detects whether the incoming connection is TLS or plaintext HTTP by
     * inspecting the first byte:
     * <ul>
     *   <li>0x14–0x17 → TLS → HttpBoot TLS pipeline</li>
     *   <li>0x41–0x5A → plaintext HTTP → {@link #createHttpsRedirectPipeline}</li>
     *   <li>other → unknown protocol → connection closed</li>
     * </ul>
     */
    public static ProtoInitializer createHttpsAlpnPipeline(ServerConfig config, RequestDispatchCallback callback, WebSocketHandshakeAuthorizer wsAuthorizer) {
        return ctx -> {
            ctx.addLastDecoder("connection-lifecycle", SINGLE_RECEIVE_SLOT, new ConnectionLifecycleHandler(callback));
            ProtoHelper.standard(SINGLE_RECEIVE_SLOT).nextRouteAsStatic("tls-detect",//
                    (context, rcvUp, sndDown) -> {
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
                        routing.branchByInitializer("tls", protocols(config, callback, true, wsAuthorizer));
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
