/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.http.client;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoPartitionBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.routing.Http2OverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.nhttp.client.internal.*;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;

/**
 * High-level HTTP/WebSocket client built on Neta.
 * @author 赵永春 (zyc@hasor.net)
 */
public class NetaHttpClient implements Closeable {
    private final NetManager           netManager;
    private final HttpClientConfig     config;
    private final HttpObjectWriter     requestWriter;
    private final Http2ClientTransport http2Transport;

    public NetaHttpClient() {
        this(new HttpClientConfig());
    }

    public NetaHttpClient(HttpClientConfig config) {
        this.config = config == null ? new HttpClientConfig() : config;
        this.netManager = new NetManager();
        this.requestWriter = HttpObjectWriter.singleExchange();
        this.http2Transport = new Http2ClientTransport(this.netManager);
    }

    public HttpClientResponse execute(Request request) throws IOException {
        return this.execute(request, this.config.getTimeoutMillis());
    }

    public HttpClientResponse execute(Request request, long timeoutMillis) throws IOException {
        ProtocolPlan plan = ProtocolPlan.http(request.getUri(), this.config);
        try (ExpectationRetry retry = ExpectationRetry.forRequest(request)) {
            if (retry == null) {
                return this.executeOnce(request, plan, timeoutMillis, null);
            }

            CompletableFuture<Void> closed = firstAttemptClose(plan);
            HttpClientResponse response = this.executeOnce(retry.initialRequest(), plan, timeoutMillis, closed);
            Request next = retry.retryRequest(response.statusCode());
            if (next == null) {
                return response;
            }

            this.awaitFirstAttemptClose(closed, timeoutMillis);
            return this.executeOnce(next, plan, timeoutMillis, null);
        }
    }

    private HttpClientResponse executeOnce(Request request, ProtocolPlan plan, long timeoutMillis, CompletableFuture<Void> firstClosed) throws IOException {
        if (plan.sharedKey != null) {
            return this.executeShared(request, plan, timeoutMillis);
        }

        Future<NetChannel> connecting = null;
        NetChannel channel = null;
        SubscribeHolder subscribeHolder = null;
        BasicFuture<HttpClientResponse> responseFuture = new BasicFuture<>();
        Http1Upload http1Upload = new Http1Upload();
        boolean awaitingResponse = false;

        try {
            connecting = this.netManager.connectAsync(plan.remoteAddress, this.http1Initializer(plan, http1Upload), TcpProvider.newConfig());
            channel = connecting.get(timeoutMillis, TimeUnit.MILLISECONDS);
            this.awaitTlsReady(channel, plan, timeoutMillis);
            subscribeHolder = this.subscribeHttp1Response(channel, request, plan.maxContentLength, responseFuture);
            RequestBatch batch = this.prepareHttp1Request(request, plan.supportsHttp11(channel));
            http1Upload.send(channel, batch).get(timeoutMillis, TimeUnit.MILLISECONDS);
            awaitingResponse = true;
            return responseFuture.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            if (channel != null) {
                if (!awaitingResponse || !(e instanceof TimeoutException)) {
                    channel.closeNow();
                }
            } else if (connecting != null) {
                connecting.cancel();
                // Completion can win the race with the timed wait without handing us its channel.
                connecting.onCompleted(done -> this.closeFailed(done.getResult()));
            }
            throw this.asIOException(e);
        } finally {
            http1Upload.cancel();
            if (subscribeHolder != null) {
                subscribeHolder.unSubscribe();
            }
            if (firstClosed != null && channel != null) {
                channel.onClose(ignored -> firstClosed.complete(null));
            }
            this.safeClose(channel);
        }
    }

    public Future<HttpClientResponse> executeAsync(Request request) {
        return this.executeAsync(request, null);
    }

    public Future<HttpClientResponse> executeAsync(Request request, HttpClientCallback callback) {
        BasicFuture<HttpClientResponse> result = new BasicFuture<>();
        ProtocolPlan plan = ProtocolPlan.http(request.getUri(), this.config);

        result.onCompleted(future -> {
            if (callback != null) {
                callback.onSuccess(future.getResult());
            }
        }).onFailed(future -> {
            if (callback != null) {
                callback.onFailure(future.getCause());
            }
        });

        ExpectationRetry retry = ExpectationRetry.forRequest(request);
        if (retry == null) {
            this.executeAsyncOnce(request, plan, result, null);
        } else {
            this.executeAsyncWithRetry(retry, plan, result);
        }
        return result;
    }

    private void executeAsyncWithRetry(ExpectationRetry retry, ProtocolPlan plan, BasicFuture<HttpClientResponse> result) {
        BasicFuture<HttpClientResponse> first = new BasicFuture<>();
        CompletableFuture<Void> closed = firstAttemptClose(plan);
        result.onFinal(ignored -> {
            first.cancel();
            closed.complete(null);
            retry.close();
        });

        this.executeRetryAttempt(retry.initialRequest(), plan, first, closed);
        // Register after the single attempt's transport cleanup listener. Shared HTTP/2
        // detaches the first stream on its owner before it admits the second request.
        first.onFinal(done -> CompletableFuture.runAsync(() -> {
            if (result.isDone()) {
                return;
            }
            if (done.isCancelled()) {
                result.cancel();
                return;
            }
            if (done.getCause() != null) {
                result.failed(done.getCause());
                return;
            }

            HttpClientResponse response = done.getResult();
            Request next = retry.retryRequest(response.statusCode());
            if (next == null) {
                result.completed(response);
            } else {
                closed.thenRunAsync(() -> this.executeRetryAttempt(next, plan, result, null));
            }
        }));
    }

    private void executeRetryAttempt(Request request, ProtocolPlan plan, BasicFuture<HttpClientResponse> result, CompletableFuture<Void> closed) {
        try {
            this.executeAsyncOnce(request, plan, result, closed);
        } catch (RuntimeException failure) {
            result.failed(this.asIOException(failure));
        }
    }

    private static CompletableFuture<Void> firstAttemptClose(ProtocolPlan plan) {
        // The shared transport serializes its stream cleanup and retry admission.
        return plan.sharedKey == null ? new CompletableFuture<>() : CompletableFuture.completedFuture(null);
    }

    private void awaitFirstAttemptClose(CompletableFuture<Void> closed, long timeoutMillis) throws IOException {
        try {
            closed.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (ExecutionException | InterruptedException | TimeoutException failure) {
            throw this.asIOException(failure);
        }
    }

    private void executeAsyncOnce(Request request, ProtocolPlan plan, BasicFuture<HttpClientResponse> result, CompletableFuture<Void> firstClosed) {
        if (result.isDone()) {
            return;
        }

        if (plan.sharedKey != null) {
            SharedExchange exchange = new SharedExchange(request, plan.maxContentLength, result);
            if (plan.secure) {
                long timeoutMillis = this.config.getTimeoutMillis();
                exchange.connected.thenRun(() -> {
                    if (!result.isDone()) {
                        exchange.ready.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS).whenComplete((ignored, failure) -> {
                            if (failure != null) {
                                result.failed(this.asIOException(failure));
                            }
                        });
                    }
                });
            }
            this.sendShared(plan, exchange, result);
            return;
        }

        Http1Upload http1Upload = new Http1Upload();
        Future<NetChannel> connecting = this.netManager.connectAsync(plan.remoteAddress, this.http1Initializer(plan, http1Upload), TcpProvider.newConfig());
        result.onFinal(done -> {
            connecting.cancel();
            NetChannel channel = connecting.getResult();
            if (channel != null) {
                if (done.isCancelled() || done.getCause() != null) {
                    http1Upload.cancel();
                    this.closeFailed(channel);
                } else if (!http1Upload.closeAfterSending(() -> this.safeClose(channel), channel::closeNow)) {
                    this.safeClose(channel);
                }
            }
        });
        connecting.onCompleted(connectFuture -> {
            NetChannel channel = connectFuture.getResult();
            if (result.isDone()) {
                this.closeFailed(channel);
                return;
            }

            channel.onClose(closed -> {
                ClientTlsDuplex tls = channel.findProtoContext(ClientTlsDuplex.class);
                if (tls == null) {
                    result.failed(new IOException("channel closed before response completed"));
                } else {
                    tls.handshake.whenComplete((ignored, failure) -> result.failed(failure == null ? new IOException("channel closed before response completed") : this.asIOException(failure)));
                }
            });

            this.whenTlsReady(channel, plan, this.config.getTimeoutMillis(), result, () -> {
                SubscribeHolder holder = this.subscribeHttp1Response(channel, request, plan.maxContentLength, result);
                // A failed call can still receive queued aggregates until channel cleanup completes.
                channel.onClose(closed -> holder.unSubscribe());
                if (firstClosed != null) {
                    channel.onClose(ignored -> firstClosed.complete(null));
                }
                if (result.isDone()) {
                    return null;
                }

                RequestBatch batch = this.prepareHttp1Request(request, plan.supportsHttp11(channel));
                // Body preparation may run caller code that cancels this request.
                if (result.isDone()) {
                    batch.release();
                } else {
                    http1Upload.send(channel, batch).whenComplete((ignored, failure) -> {
                        if (failure != null) {
                            result.failed(failure);
                        }
                    });
                }
                return null;
            });
        }).onFailed(connectFuture -> result.failed(connectFuture.getCause()));
    }

    private HttpClientResponse executeShared(Request request, ProtocolPlan plan, long timeoutMillis) throws IOException {
        BasicFuture<HttpClientResponse> result = new BasicFuture<>();
        SharedExchange exchange = new SharedExchange(request, plan.maxContentLength, result);
        this.sendShared(plan, exchange, result);
        boolean awaitingResponse = false;
        try {
            exchange.connected.get(timeoutMillis, TimeUnit.MILLISECONDS);
            exchange.ready.get(timeoutMillis, TimeUnit.MILLISECONDS);
            // The caller-supplied body producer runs before the timed socket write.
            exchange.prepared.get();
            exchange.written.get(timeoutMillis, TimeUnit.MILLISECONDS);
            awaitingResponse = true;
            return result.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            if (awaitingResponse && failure instanceof TimeoutException) {
                result.failed(new SocketTimeoutException("response read timed out"));
            } else {
                result.cancel();
            }
            throw this.asIOException(failure);
        }
    }

    private void sendShared(ProtocolPlan plan, SharedExchange exchange, BasicFuture<HttpClientResponse> result) {
        try {
            boolean requireHttp2 = plan.versionPolicy == HttpVersionPolicy.HTTP_2;
            Http2ClientTransport.Route route = new Http2ClientTransport.Route(plan.sharedKey, plan.remoteAddress, plan.sslConfig, !requireHttp2, plan.maxContentLength);
            this.http2Transport.execute(route, exchange.request, result, exchange);
        } catch (RuntimeException failure) {
            result.failed(this.asIOException(failure));
        }
    }

    public WebSocketClientSession openWebSocket(String uri, WebSocketClientHandler handler) throws IOException {
        return this.openWebSocket(URI.create(uri), handler, this.config.getTimeoutMillis());
    }

    public WebSocketClientSession openWebSocket(URI uri, WebSocketClientHandler handler, long timeoutMillis) throws IOException {
        try {
            return this.openWebSocketAsync(uri, handler, timeoutMillis).get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            throw this.asIOException(e);
        }
    }

    public Future<WebSocketClientSession> openWebSocketAsync(String uri, WebSocketClientHandler handler) {
        return this.openWebSocketAsync(URI.create(uri), handler, this.config.getTimeoutMillis());
    }

    public Future<WebSocketClientSession> openWebSocketAsync(URI uri, WebSocketClientHandler handler, long timeoutMillis) {
        ProtocolPlan plan = ProtocolPlan.websocket(uri, this.config);
        BasicFuture<WebSocketClientSession> result = new BasicFuture<>();
        WebSocketClientHandler actualHandler = handler == null ? new WebSocketClientHandler() {
        } : handler;

        this.netManager.connectAsync(plan.remoteAddress, this.websocketInitializer(plan), TcpProvider.newConfig()).onCompleted(connectFuture -> {
            NetChannel channel = connectFuture.getResult();
            final SubscribeHolder[] subscription = new SubscribeHolder[1];
            final AtomicReference<ClientWebSocketSession> sessionRef = new AtomicReference<>();

            result.onFailed(done -> {
                if (subscription[0] != null) {
                    subscription[0].unSubscribe();
                }
                this.closeFailed(channel);
                this.safeOnError(actualHandler, sessionRef.get(), done.getCause());
            });

            this.whenTlsReady(channel, plan, timeoutMillis, result, () -> {
                subscription[0] = channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> this.dispatchWebSocketPayload(uri, channel, actualHandler, sessionRef, subscription, result, payload));
                if (result.isDone()) {
                    subscription[0].unSubscribe();
                    return null;
                }

                FullHttpRequest handshakeRequest = this.websocketHandshake(uri, channel, plan);
                channel.sendData(handshakeRequest).onFailed(sendFuture -> result.failed(sendFuture.getCause()));
                return null;
            });
        }).onFailed(connectFuture -> {
            Throwable error = connectFuture.getCause();
            result.failed(error);
            this.safeOnError(actualHandler, null, error);
        });

        return result;
    }

    @Override
    public void close() throws IOException {
        try {
            this.http2Transport.close();
        } finally {
            this.netManager.shutdown();
        }
    }

    private RequestBatch prepareHttp1Request(Request request, boolean peerSupportsHttp11) throws IOException {
        return new RequestBatch(this.requestWriter.write(request, HttpVersion.HTTP_1_1, peerSupportsHttp11));
    }

    private SubscribeHolder subscribeHttp1Response(NetChannel channel, Request request, int maxContentLength, BasicFuture<HttpClientResponse> responseFuture) {
        return channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
            if (payload.getError() != null) {
                responseFuture.failed(payload.getError());
                return;
            }

            Object message = payload.getData();
            if (message instanceof FullHttpResponse response) {
                if (responseFuture.isDone() || response.streamId() != 0) {
                    response.release();
                    return;
                }
                if (response.isBad()) {
                    IOException failure = new IOException("Invalid HTTP response: " + response.badReason());
                    response.release();
                    responseFuture.failed(failure);
                    return;
                }

                int status = response.status().code();
                if (status >= 100 && status < 200 && status != 101) {
                    response.release();
                    return;
                }

                HttpClientResponse snapshot;
                try {
                    snapshot = HttpClientResponse.of(request.getUri(), request.method(), response, maxContentLength);
                } catch (HttpProtocolException failure) {
                    responseFuture.failed(this.asIOException(failure));
                    return;
                }
                responseFuture.completed(snapshot);
            }
        });
    }

    private void dispatchWebSocketPayload(URI uri, NetChannel channel, WebSocketClientHandler handler, AtomicReference<ClientWebSocketSession> sessionRef, SubscribeHolder[] subscription, BasicFuture<WebSocketClientSession> result, PlayLoad payload) {
        if (payload.getError() != null) {
            if (!result.isDone()) {
                result.failed(payload.getError());
            } else {
                this.safeOnError(handler, sessionRef.get(), payload.getError());
            }
            return;
        }

        Object message = payload.getData();
        if (message instanceof WebSocketHandshakeEvent handshakeEvent) {
            ClientWebSocketSession session = new ClientWebSocketSession(uri, channel, handshakeEvent.streamId(), handshakeEvent.subProtocol());
            sessionRef.set(session);
            result.completed(session);
            this.safeOnOpen(handler, session);
            handshakeEvent.release();
            return;
        }

        if (message instanceof FullHttpResponse response) {
            IOException error = new IOException("websocket handshake rejected: " + response.status().code() + " " + response.status().reasonPhrase());
            response.release();
            if (!result.isDone()) {
                result.failed(error);
            } else {
                this.safeOnError(handler, sessionRef.get(), error);
            }
            return;
        }

        ClientWebSocketSession session = sessionRef.get();
        if (message instanceof TextWebSocketMessage textMessage) {
            try {
                this.safeOnText(handler, session, new String(textMessage.content().asByteArray(), StandardCharsets.UTF_8));
            } finally {
                textMessage.release();
            }
            return;
        }

        if (message instanceof BinaryWebSocketMessage binaryMessage) {
            try {
                this.safeOnBinary(handler, session, binaryMessage.content().asByteArray());
            } finally {
                binaryMessage.release();
            }
            return;
        }

        if (message instanceof PingWebSocketEvent pingEvent) {
            try {
                this.safeOnPing(handler, session, pingEvent.content().asByteArray());
            } finally {
                pingEvent.release();
            }
            return;
        }

        if (message instanceof PongWebSocketEvent pongEvent) {
            try {
                this.safeOnPong(handler, session, pongEvent.content().asByteArray());
            } finally {
                pongEvent.release();
            }
            return;
        }

        if (message instanceof WebSocketCloseEvent closeEvent) {
            try {
                if (session != null) {
                    session.markClosed();
                }
                this.safeOnClose(handler, session, closeEvent.statusCode(), closeEvent.reason());
            } finally {
                closeEvent.release();
                if (subscription[0] != null) {
                    subscription[0].unSubscribe();
                }
                this.safeClose(channel);
            }
        }
    }

    private FullHttpRequest websocketHandshake(URI uri, NetChannel channel, ProtocolPlan plan) throws IOException {
        HttpVersion requestVersion = this.resolveRequestVersion(channel, plan);
        if (requestVersion.majorVersion() == 2) {
            return WebSocketUtils.createHttp2Handshake(this.config.getWebSocketVersion(), uri.toString());
        }

        return WebSocketUtils.createHandshake(this.config.getWebSocketVersion(), uri.toString());
    }

    private void awaitTlsReady(NetChannel channel, ProtocolPlan plan, long timeoutMillis) throws IOException {
        if (!plan.secure) {
            return;
        }

        try {
            channel.findProtoContext(ClientTlsDuplex.class).handshake.get(timeoutMillis, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw this.asIOException(e);
        }
    }

    private void whenTlsReady(NetChannel channel, ProtocolPlan plan, long timeoutMillis, BasicFuture<?> result, Callable<?> action) {
        CompletableFuture<Void> handshake = plan.secure ? channel.findProtoContext(ClientTlsDuplex.class).handshake.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS) : CompletableFuture.completedFuture(null);
        handshake.whenComplete((ignored, failure) -> {
            // A TLS event holds the pipeline lock; application sends run on the existing task executor.
            ((SoContextService) this.netManager.getContext()).submitSoTask(new SimpleTask(() -> {
                if (result.isDone()) {
                    return;
                }
                if (failure != null) {
                    result.failed(this.asIOException(failure));
                    return;
                }

                try {
                    action.call();
                } catch (Throwable e) {
                    result.failed(this.asIOException(e));
                }
            }), null).onFailed(done -> result.failed(this.asIOException(done.getCause())));
        });
    }

    private HttpVersion resolveRequestVersion(NetChannel channel, ProtocolPlan plan) throws IOException {
        if (!plan.secure) {
            return plan.preferredVersion;
        }

        if (plan.versionPolicy == HttpVersionPolicy.HTTP_1_1) {
            return HttpVersion.HTTP_1_1;
        }

        SslContext sslContext = channel.findProtoContext(SslContext.class);
        String protocol = sslContext != null ? sslContext.getApplicationProtocol() : null;
        if (StringUtils.equals("h2", protocol)) {
            return HttpVersion.HTTP_2_0;
        }
        if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
            throw new IOException("HTTP/2 requires TLS ALPN negotiation of h2");
        }

        return HttpVersion.HTTP_1_1;
    }

    private ProtoInitializer http1Initializer(ProtocolPlan plan, Http1Upload http1Upload) {
        return ctx -> {
            if (plan.secure) {
                ctx.addLast("ssl", new ClientTlsDuplex(plan.sslConfig));
            }
            ctx.addLast("http-codec", new HttpClientDuplex(false));
            ctx.addLastDecoder("http-aggregator", http1Upload.responseAggregator(plan.maxContentLength));
            ctx.addLast("http-call", new ProtoHandler<HttpObject, HttpObject>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                }
            }, RequestBatch.ENCODER);
        };
    }

    private ProtoInitializer websocketInitializer(ProtocolPlan plan) {
        return ctx -> {
            Http2Settings h2Settings = Http2Settings.defaultLocalSettings(false).enablePush(false);
            if (plan.secure && plan.versionPolicy == HttpVersionPolicy.AUTO) {
                ProtoHelper.standard()//
                        .nextDuplex("ssl", new ClientTlsDuplex(plan.sslConfig))//
                        .nextRouteAsStatic("alpn", new Http2OverTlsRoute(), routing -> {
                            routing.branch(HttpRouteKey.BRANCH_H1, branch -> branch//
                                    .nextDuplex("http-client", new HttpClientDuplex())//
                                    .nextDuplex("client-route", this.newHttp1WebSocketRoute()));
                            routing.branch(HttpRouteKey.BRANCH_H2, branch -> branch//
                                    .nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings))//
                                    .nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings))//
                                    .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), this::configureHttp2WebSocketPartitions));
                        }).config(ctx);
                return;
            }

            if (plan.secure) {
                if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
                    ProtoHelper.standard()//
                            .nextDuplex("ssl", new ClientTlsDuplex(plan.sslConfig))//
                            .nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings))//
                            .nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings))//
                            .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -> this.configureHttp2WebSocketPartitions(partition))//
                            .config(ctx);
                } else {
                    ProtoHelper.standard()//
                            .nextDuplex("ssl", new ClientTlsDuplex(plan.sslConfig))//
                            .nextDuplex("http-client", new HttpClientDuplex())//
                            .nextDuplex("client-route", this.newHttp1WebSocketRoute())//
                            .config(ctx);
                }
                return;
            }

            if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
                ProtoHelper.standard()//
                        .nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings))//
                        .nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings))//
                        .nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -> this.configureHttp2WebSocketPartitions(partition))//
                        .config(ctx);
            } else {
                ProtoHelper.standard()//
                        .nextDuplex("http-client", new HttpClientDuplex())//
                        .nextDuplex("client-route", this.newHttp1WebSocketRoute())//
                        .config(ctx);
            }
        };
    }

    private void configureHttp2WebSocketPartitions(ProtoPartitionBuilder<HttpObject, HttpObject> partition) {
        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
        partition.policy(policy).byDefault(partitionCtx -> {
            partitionCtx.addLast("h2-control-events", new Http2ObjectStreamManager(partition.control(), policy));
        }).byInitializer(partitionCtx -> {
            final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
            ProtoRoutingBuilder<HttpObject, HttpObject> routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault(HttpRouteKey.BRANCH_H1, branchCtx -> {
                branchCtx.addLast("ws-over-http", new WebSocketClientUpgradeRouteDuplex(routingControl[0], this.config.getWebSocketVersion(), HttpRouteKey.BRANCH_SOCKET));
                branchCtx.addLast("http-agg", new HttpClientDuplexAggregator(this.config.getMaxContentLength()));
            }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
                branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion()));
                branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
            });
            routingControl[0] = routing.control();
            partitionCtx.addLast("client-route", routing.build());
        });
    }

    private ProtoDuplex<HttpObject, ?, ?, HttpObject> newHttp1WebSocketRoute() {
        final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
        ProtoRoutingBuilder<HttpObject, HttpObject> routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault(HttpRouteKey.BRANCH_H1, branchCtx -> {
            branchCtx.addLast("ws-over-http", new WebSocketClientUpgradeRouteDuplex(routingControl[0], this.config.getWebSocketVersion(), HttpRouteKey.BRANCH_SOCKET));
            branchCtx.addLastDecoder("http-aggregator", new HttpResponseAggregator(this.config.getMaxContentLength()));
        }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
            branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion()));
            branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
        });
        routingControl[0] = routing.control();
        return routing.build();
    }

    private IOException asIOException(Throwable throwable) {
        if (throwable instanceof ExecutionException) {
            return this.asIOException(throwable.getCause());
        }
        if (throwable instanceof TimeoutException) {
            return new IOException(throwable);
        }
        if (throwable instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new IOException(throwable);
        }
        if (throwable instanceof IOException) {
            return (IOException) throwable;
        }

        return new IOException(throwable);
    }

    private void closeFailed(NetChannel channel) {
        // Result listeners hold their future's monitor; acquire channel locks on the task executor.
        ((SoContextService) this.netManager.getContext()).submitSoTask(new SimpleTask(channel::closeNow), null);
    }

    private void safeClose(NetChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (Throwable ignored) {
        }
    }

    private void safeOnOpen(WebSocketClientHandler handler, WebSocketClientSession session) {
        try {
            handler.onOpen(session);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnText(WebSocketClientHandler handler, WebSocketClientSession session, String message) {
        try {
            handler.onText(session, message);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnBinary(WebSocketClientHandler handler, WebSocketClientSession session, byte[] data) {
        try {
            handler.onBinary(session, data);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnPing(WebSocketClientHandler handler, WebSocketClientSession session, byte[] data) {
        try {
            handler.onPing(session, data);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnPong(WebSocketClientHandler handler, WebSocketClientSession session, byte[] data) {
        try {
            handler.onPong(session, data);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnClose(WebSocketClientHandler handler, WebSocketClientSession session, int statusCode, String reason) {
        try {
            handler.onClose(session, statusCode, reason);
        } catch (Throwable ignored) {
        }
    }

    private void safeOnError(WebSocketClientHandler handler, WebSocketClientSession session, Throwable error) {
        try {
            handler.onError(session, error);
        } catch (Throwable ignored) {
        }
    }

    private static SslConfig configureSsl(SslConfig target, URI uri, HttpVersionPolicy versionPolicy) {
        target.setPeerHost(uri.getHost());
        target.setSniHostName(uri.getHost());
        target.setEndpointAlgorithm("HTTPS");

        if (versionPolicy == HttpVersionPolicy.HTTP_2) {
            target.setAppProtocol(new String[] { "h2" });
        } else if (versionPolicy == HttpVersionPolicy.HTTP_1_1) {
            target.setAppProtocol(new String[] { "http/1.1" });
            target.setDefaultAppProtocol("http/1.1");
        } else {
            target.setAppProtocol(new String[] { "h2", "http/1.1" });
            target.setDefaultAppProtocol("http/1.1");
        }
        return target;
    }

    private static final class SharedExchange implements Http2ClientTransport.Exchange<HttpClientResponse> {
        private final Request                 request;
        private final int                     maxContentLength;
        private final CompletableFuture<Void> connected = new CompletableFuture<>();
        private final CompletableFuture<Void> ready     = new CompletableFuture<>();
        private final CompletableFuture<Void> prepared  = new CompletableFuture<>();
        private final CompletableFuture<Void> written   = new CompletableFuture<>();

        private SharedExchange(Request request, int maxContentLength, BasicFuture<HttpClientResponse> result) {
            this.request = request;
            this.maxContentLength = maxContentLength;
            result.onFinal(done -> {
                this.connected.complete(null);
                this.ready.complete(null);
                this.prepared.complete(null);
                this.written.complete(null);
            });
        }

        @Override
        public void connected() {
            this.connected.complete(null);
        }

        @Override
        public void beforeWrite(Http1Upload upload) {
            this.ready.complete(null);
        }

        @Override
        public void prepared() {
            this.prepared.complete(null);
        }

        @Override
        public void written() {
            this.written.complete(null);
        }

        @Override
        public HttpClientResponse response(FullHttpResponse response) {
            return HttpClientResponse.of(this.request.getUri(), this.request.method(), response, this.maxContentLength);
        }
    }

    private static final class ClientTlsDuplex extends SslDuplex {
        private final CompletableFuture<Void> handshake = new CompletableFuture<>();

        private ClientTlsDuplex(SslConfig config) {
            super(config);
        }

        @Override
        public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
            super.onInit(name, rcvSize, sndSize, context);
            context.context(ClientTlsDuplex.class, this);
        }

        @Override
        public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) throws Throwable {
            this.handshake.completeExceptionally(error);
            return super.onError(context, isRcv, error, holder);
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                this.handshake.complete(null);
            }
            return super.onEvent(context, event, isRcv);
        }

        @Override
        public void onClose(ProtoContext context) {
            this.handshake.completeExceptionally(new IOException("channel closed before TLS handshake completed"));
            super.onClose(context);
        }
    }

    private static final class ProtocolPlan {
        private final URI                uri;
        private final boolean            secure;
        private final HttpVersionPolicy  versionPolicy;
        private final HttpVersion        preferredVersion;
        private final InetSocketAddress  remoteAddress;
        private final int                maxContentLength;
        private final Http2ConnectionKey sharedKey;
        private final SslConfig          sslConfig;

        private ProtocolPlan(URI uri, HttpClientConfig clientConfig, boolean secure, boolean ordinaryHttp) {
            if (StringUtils.isBlank(uri.getHost())) {
                throw new IllegalArgumentException("uri host must not be blank: " + uri);
            }

            this.uri = uri;
            this.secure = secure;
            HttpVersionPolicy policy = clientConfig.getVersionPolicy();
            this.preferredVersion = policy == HttpVersionPolicy.HTTP_2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
            this.versionPolicy = policy;

            int port = uri.getPort();
            if (port < 0) {
                port = secure ? 443 : 80;
            }

            this.maxContentLength = clientConfig.getMaxContentLength();
            SslConfig sslOptions = secure ? Http2ConnectionKey.copyTlsOptions(clientConfig.getSslConfig()) : null;
            boolean requireHttp2 = policy == HttpVersionPolicy.HTTP_2;
            boolean share = ordinaryHttp && (requireHttp2 || (secure && policy == HttpVersionPolicy.AUTO));
            // The pool key and the dial use the same caller configuration snapshot.
            this.sharedKey = share ? Http2ConnectionKey.of(uri, sslOptions, requireHttp2, this.maxContentLength) : null;
            this.sslConfig = secure ? configureSsl(sslOptions, uri, policy) : null;
            this.remoteAddress = new InetSocketAddress(uri.getHost(), port);
        }

        private boolean supportsHttp11(NetChannel channel) {
            if (this.versionPolicy == HttpVersionPolicy.HTTP_1_1) {
                return true;
            }

            SslContext ssl = this.secure ? channel.findProtoContext(SslContext.class) : null;
            return ssl != null && StringUtils.equals("http/1.1", ssl.getApplicationProtocol());
        }

        private static ProtocolPlan http(URI uri, HttpClientConfig clientConfig) {
            String scheme = uri.getScheme();
            if (!StringUtils.equalsIgnoreCase("http", scheme) && !StringUtils.equalsIgnoreCase("https", scheme)) {
                throw new IllegalArgumentException("unsupported HTTP scheme: " + scheme);
            }

            return new ProtocolPlan(uri, clientConfig, StringUtils.equalsIgnoreCase("https", scheme), true);
        }

        private static ProtocolPlan websocket(URI uri, HttpClientConfig clientConfig) {
            String scheme = uri.getScheme();
            if (!StringUtils.equalsIgnoreCase("ws", scheme) && !StringUtils.equalsIgnoreCase("wss", scheme)) {
                throw new IllegalArgumentException("unsupported WebSocket scheme: " + scheme);
            }

            return new ProtocolPlan(uri, clientConfig, StringUtils.equalsIgnoreCase("wss", scheme), false);
        }
    }

    private static final class ClientWebSocketSession implements WebSocketClientSession {
        private final    URI        uri;
        private final    NetChannel channel;
        private final    long       streamId;
        private final    String     subProtocol;
        private volatile boolean    open = true;

        private ClientWebSocketSession(URI uri, NetChannel channel, long streamId, String subProtocol) {
            this.uri = uri;
            this.channel = channel;
            this.streamId = streamId;
            this.subProtocol = subProtocol;
        }

        @Override
        public URI uri() {
            return this.uri;
        }

        @Override
        public long streamId() {
            return this.streamId;
        }

        @Override
        public String subProtocol() {
            return this.subProtocol;
        }

        @Override
        public boolean isOpen() {
            return this.open && !this.channel.isClose();
        }

        @Override
        public void sendText(String message) throws IOException {
            this.send(WebSocketUtils.textMessage(ByteBuf.wrap((StringUtils.defaultString(message)).getBytes(StandardCharsets.UTF_8))).streamId(this.streamId));
        }

        @Override
        public void sendBinary(byte[] data) throws IOException {
            this.send(WebSocketUtils.binaryMessage(ByteBuf.wrap(data == null ? new byte[0] : data)).streamId(this.streamId));
        }

        @Override
        public void sendPing(byte[] data) {
            PingWebSocketEvent event = WebSocketUtils.pingEvent(ByteBuf.wrap(data == null ? new byte[0] : data));
            event.streamId(this.streamId);
            this.channel.fireEvent(PingWebSocketEvent.class, event);
        }

        @Override
        public void sendPong(byte[] data) {
            PongWebSocketEvent event = WebSocketUtils.pongEvent(ByteBuf.wrap(data == null ? new byte[0] : data));
            event.streamId(this.streamId);
            this.channel.fireEvent(PongWebSocketEvent.class, event);
        }

        @Override
        public void close() throws IOException {
            this.close(1000, "normal closure");
        }

        @Override
        public void close(int statusCode, String reason) throws IOException {
            this.open = false;
            this.send(WebSocketUtils.closeFrame(statusCode, reason).streamId(this.streamId));
            this.channel.close().await();
        }

        private void send(Object message) throws IOException {
            try {
                this.channel.sendData(message).get();
            } catch (Throwable e) {
                throw e instanceof IOException ? (IOException) e : new IOException(e);
            }
        }

        private void markClosed() {
            this.open = false;
        }
    }
}
