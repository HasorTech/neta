/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.handshake;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketHandshakeLifecycleTest extends AbstractWebSocketTest {
    private static final String WS_URI                  = "ws://example.com/chat";
    private static final String LEGACY_URI              = "ws://example.com/legacy";
    private static final String OUTBOUND_SIZE_FLASH_KEY = "test.outbound.size";
    private              long   activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test-owned protocol outputs must be released");
    }

    private static WebSocketHandshakeEvent handshakeEvent(Iterable<SoEvent> events) {
        if (events == null) {
            return null;
        }

        for (SoEvent event : events) {
            if (event != null && event.getData() instanceof WebSocketHandshakeEvent) {
                return (WebSocketHandshakeEvent) event.getData();
            }
        }

        return null;
    }

    private static ProtoHandler<HttpObject, HttpObject> errorRecorder(List<Throwable> errors, AtomicInteger outboundCountAtError) {
        return new ThroughProtoHandler<HttpObject>() {
            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                errors.add(e);
                Object outboundSize = context.flash(OUTBOUND_SIZE_FLASH_KEY);
                outboundCountAtError.set(outboundSize instanceof Integer ? (Integer) outboundSize : -1);
                return ProtoStatus.Next;
            }
        };
    }

    private static ProtoHandler<HttpObject, HttpObject> outboundCountRecorder(AtomicInteger encodedCount) {
        return new ThroughProtoHandler<HttpObject>() {
            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                context.flash(OUTBOUND_SIZE_FLASH_KEY, encodedCount.get());
                return ProtoStatus.Next;
            }
        };
    }

    private static DefaultFullHttpResponse newUpgradeResponse(String key) {
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS);
        response.streamId(11);
        response.setHeader(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET);
        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE);
        response.setHeader(HttpHeaderNames.SEC_WEBSOCKET_ACCEPT, computeAcceptKey(key));
        return response;
    }

    @Test
    public void testServerRfc6455HandshakeCreatesReadyContextAndAuthorizerSeesRequest() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicLong requestStreamId = new AtomicLong(-1);
            AtomicReference<WebSocketVersion> requestVersion = new AtomicReference<>();
            AtomicReference<String> requestPath = new AtomicReference<>();
            AtomicReference<String> requestProtocols = new AtomicReference<>();
            AtomicReference<String> requestExtensions = new AtomicReference<>();
            AtomicReference<String> requestKey = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    requestStreamId.set(request.streamId());
                    requestVersion.set(request.version());
                    requestPath.set(request.requestPath());
                    requestProtocols.set(request.requestedProtocols());
                    requestExtensions.set(request.requestedExtensions());
                    requestKey.set(request.header(HttpHeaderNames.SEC_WEBSOCKET_KEY));
                    callback.accept();
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
            request.streamId(7);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "graphql-ws");
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, "permessage-deflate");
            String wsKey = request.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY);

            List<HttpObject> inbound = receiveAndIntBound(pipe, request);
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);
            HttpHeaders headers = (HttpHeaders) outbound.get(1);
            HttpContent content = (HttpContent) outbound.get(2);
            WebSocketContext webSocketContext = WebSocketRegistry.resolve(pipe.channel());
            WebSocketHandshakeEvent handshakeEvent = handshakeEvent(pipe.channelEvents());

            assertTrue(inbound.isEmpty());
            assertEquals(7L, requestStreamId.get());
            assertEquals(WebSocketVersion.V13, requestVersion.get());
            assertEquals("/chat", requestPath.get());
            assertEquals("graphql-ws", requestProtocols.get());
            assertEquals("permessage-deflate", requestExtensions.get());
            assertEquals(wsKey, requestKey.get());
            assertNotNull(webSocketContext);
            assertTrue(webSocketContext.isReady());

            assertNotNull(handshakeEvent);
            assertTrue(handshakeEvent.isServer());
            assertEquals(WebSocketVersion.V13.code(), handshakeEvent.version());
            assertEquals("/chat", handshakeEvent.requestPath());
            assertEquals(HttpMethod.GET, handshakeEvent.requestMethod());
            assertEquals(HttpVersion.HTTP_1_1, handshakeEvent.requestProtocolVersion());
            assertEquals(WebSocketVersion.V13.code(), webSocketContext.version());
            assertEquals("/chat", webSocketContext.requestPath());

            assertEquals(3, outbound.size());
            assertEquals(101, response.status().code());
            assertEquals(computeAcceptKey(wsKey), headers.getString(HttpHeaderNames.SEC_WEBSOCKET_ACCEPT));
            assertEquals(0, content.content().readableBytes());
        });
    }

    @Test
    public void testServerLegacyV0HandshakeCreatesReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicReference<WebSocketHandshakeRequest> requestRef = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    requestRef.set(request);
                    callback.accept();
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V0, authorizer));
            }, VrtSoConfig.asServer());

            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.setHeader(HttpHeaderNames.ORIGIN, "http://example.com");
            headers.setHeader(HttpHeaderNames.HOST, "example.com");
            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V0, LEGACY_URI, headers));
            List<Object> outbound = drainQueue(pipe.channelOutbound());

            try {
                HttpResponse response = (HttpResponse) outbound.get(0);
                HttpHeaders responseHeaders = (HttpHeaders) outbound.get(1);
                HttpContent content = (HttpContent) outbound.get(2);
                WebSocketContext webSocketContext = WebSocketRegistry.resolve(pipe.channel());

                assertTrue(inbound.isEmpty());
                assertNotNull(requestRef.get());
                assertEquals(WebSocketVersion.V0, requestRef.get().version());
                assertEquals("/legacy", requestRef.get().requestPath());
                assertNotNull(webSocketContext);
                assertTrue(webSocketContext.isReady());
                assertEquals(WebSocketVersion.V0.code(), webSocketContext.version());
                assertEquals("/legacy", webSocketContext.requestPath());
                assertEquals(3, outbound.size());
                assertEquals(101, response.status().code());
                assertEquals("WebSocket", responseHeaders.getString(HttpHeaderNames.UPGRADE));
                assertEquals("http://example.com", responseHeaders.getString(HttpHeaderNames.SEC_WEBSOCKET_ORIGIN));
                assertEquals("ws://example.com/legacy", responseHeaders.getString(HttpHeaderNames.SEC_WEBSOCKET_LOCATION));
                assertEquals(16, content.content().readableBytes());
            } finally {
                free(inbound);
                free(outbound);
            }
        });
    }

    @Test
    public void testServerRejectsMalformedHandshakeWithoutReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asServer());

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
            request.setHeader(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET);
            request.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");

            List<HttpObject> inbound = receiveAndIntBound(pipe, request);
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertEquals(3, outbound.size());
            assertEquals(400, response.status().code());
        });
    }

    @Test
    public void testAuthorizerAcceptsAndAppendsResponseHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    assertEquals("/chat", request.requestPath());
                    DefaultHttpHeaders headers = new DefaultHttpHeaders();
                    headers.setHeader("X-Accept", "ok");
                    headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat");
                    callback.accept(headers);
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat");
            List<HttpObject> inbound = receiveAndIntBound(pipe, request);
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);
            HttpHeaders headers = (HttpHeaders) outbound.get(1);
            WebSocketContext webSocketContext = WebSocketRegistry.resolve(pipe.channel());

            assertTrue(inbound.isEmpty());
            assertNotNull(webSocketContext);
            assertTrue(webSocketContext.isReady());
            assertEquals("chat", webSocketContext.subProtocol());
            assertNull(webSocketContext.extensions());
            assertEquals(101, response.status().code());
            assertEquals("ok", headers.getString("X-Accept"));
            assertEquals("chat", headers.getString(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL));
            assertNull(headers.getString(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS));
        });
    }

    @Test
    public void testAuthorizerSelectingUnsupportedSubProtocolBecomesBadRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    DefaultHttpHeaders headers = new DefaultHttpHeaders();
                    headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
                    callback.accept(headers);
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat, graphql-ws");
            List<HttpObject> inbound = receiveAndIntBound(pipe, request);
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertEquals(3, outbound.size());
            assertEquals(400, response.status().code());
        });
    }

    @Test
    public void testAuthorizerRejectsWithDefaultForbidden() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> callback.reject();
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);
            HttpHeaders headers = (HttpHeaders) outbound.get(1);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertEquals(403, response.status().code());
            assertFalse(headers.containsHeader(HttpHeaderNames.ALLOW));
            assertEquals("0", headers.getString(HttpHeaderNames.CONTENT_LENGTH));
        });
    }

    @Test
    public void testMethodNotAllowedRequiresAllowBeforeCompletingAuthorization() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    HttpStatus status = HttpStatus.METHOD_NOT_ALLOWED;
                    assertThrows(IllegalArgumentException.class, () -> callback.reject(status));
                    assertThrows(IllegalArgumentException.class, () -> callback.reject(status, null, null));
                    assertThrows(IllegalArgumentException.class, () -> callback.reject(status.code(), status.reasonPhrase(), null, null));
                    for (String value : List.of("GET POST", "GET,", "GET,,HEAD")) {
                        HttpHeaders invalid = new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.ALLOW, value);
                        try {
                            assertThrows(IllegalArgumentException.class, () -> callback.reject(status, invalid, null));
                        } finally {
                            invalid.release();
                        }
                    }
                    callback.reject();
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertTrue(inbound.isEmpty());
            assertEquals(403, response.status().code());
        });
    }

    @Test
    public void testAuthorizerExceptionTurnsInto500AndClosesChannel() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    throw new IllegalStateException("boom");
                };
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            CountDownLatch closed = new CountDownLatch(1);
            pipe.channel().onClose(ignored -> closed.countDown());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            // The failure response goes through the write queue before the channel closes.
            assertTrue(closed.await(3, TimeUnit.SECONDS), "the failed handshake must close the channel");
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            assertFalse(outbound.isEmpty(), "the failure response must precede channel closure");
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertEquals(500, response.status().code());
            assertTrue(pipe.channel().isClose());
        });
    }

    @Test
    public void testAuthorizerExceptionTurnsInto500AndStillReachesServerPipelineErrorHandlers() throws Throwable {
        autoCloseNeta(neta -> {
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            AtomicInteger outboundCountAtError = new AtomicInteger(-1);
            AtomicInteger encodedCount = new AtomicInteger();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> {
                    throw new IllegalStateException("boom");
                };
                ctx.addLastEncoder("encoded-probe", (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                        encodedCount.incrementAndGet();
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
                ctx.addLastDecoder("order-probe", outboundCountRecorder(encodedCount));
                ctx.addLastDecoder("probe", errorRecorder(errors, outboundCountAtError));
            }, VrtSoConfig.asServer());
            AtomicInteger deliveredCount = new AtomicInteger();
            AtomicInteger deliveredAtClose = new AtomicInteger(-1);
            CountDownLatch closedNotification = new CountDownLatch(1);
            pipe.channel().subscribe(p -> p.isOutbound() && p.getError() == null, SubscribeMode.SYNC, p -> deliveredCount.incrementAndGet());
            pipe.channel().onClose(closed -> {
                deliveredAtClose.set(deliveredCount.get());
                closedNotification.countDown();
            });

            List<Throwable> inboundErrors = new CopyOnWriteArrayList<>();
            pipe.channel().subscribe(p -> p.isInbound() && p.getError() != null, SubscribeMode.SYNC, p -> inboundErrors.add(p.getError()));

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            assertTrue(pipe.channel().isClose(), "the failed handshake must initiate closure");
            pipe.channel().close().get(3, TimeUnit.SECONDS);
            assertTrue(closedNotification.await(3, TimeUnit.SECONDS));
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertTrue(inbound.isEmpty());
            assertEquals(500, response.status().code());
            assertTrue(waitUntil(() -> !errors.isEmpty() && !inboundErrors.isEmpty(), 1000L));
            assertEquals("websocket handshake authorizer failed", errors.get(0).getMessage());
            assertEquals("websocket handshake authorizer failed", inboundErrors.get(0).getMessage());
            assertNotNull(errors.get(0).getCause());
            assertEquals("boom", errors.get(0).getCause().getMessage());
            assertEquals(3, outboundCountAtError.get(), "response must be encoded before notifying error handlers");
            assertEquals(3, outbound.size());
            assertInstanceOf(LastHttpContent.class, outbound.get(2));
            assertEquals(3, deliveredAtClose.get(), "complete response must precede channel closure");
        });
    }

    @Test
    public void testAsyncAuthorizerAcceptProducesReadyContextAndResponse() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicReference<WebSocketHandshakeCallback> asyncCallback = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> asyncCallback.set(callback);
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertTrue(drainQueue(pipe.channelOutbound()).isEmpty());

            asyncCallback.get().accept();

            assertTrue(waitUntil(() -> WebSocketUtils.isReady(pipe.channel()), 1000L));
            assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000L));
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            HttpResponse response = (HttpResponse) outbound.get(0);

            assertEquals(101, response.status().code());
        });
    }

    @Test
    public void testAsyncAuthorizerRejectsWithoutReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicReference<WebSocketHandshakeCallback> asyncCallback = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> asyncCallback.set(callback);
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));

            asyncCallback.get().reject(HttpStatus.FORBIDDEN, "denied".getBytes(StandardCharsets.UTF_8));

            assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000L));
            List<Object> outbound = drainQueue(pipe.channelOutbound());
            try {
                HttpResponse response = (HttpResponse) outbound.get(0);
                HttpHeaders headers = (HttpHeaders) outbound.get(1);

                assertNull(WebSocketRegistry.resolve(pipe.channel()));
                assertEquals(403, response.status().code());
                assertEquals("6", headers.getString(HttpHeaderNames.CONTENT_LENGTH));
            } finally {
                free(inbound);
                free(outbound);
            }
        });
    }

    @Test
    public void testAsyncAuthorizerPendingStateRejectsAdditionalInboundData() throws Throwable {
        autoCloseNeta(neta -> {
            List<WebSocketHandshakeCallback> asyncCallback = new ArrayList<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> asyncCallback.add(callback);
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            assertTrue(receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI)).isEmpty());
            assertTrue(drainQueue(pipe.channelOutbound()).isEmpty());

            assertTrue(receiveAndIntBound(pipe, new DefaultHttpByteBuf(ascii("abc"))).isEmpty());
            assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000L));
            List<Object> rejected = drainQueue(pipe.channelOutbound());
            HttpResponse rejectedResponse = (HttpResponse) rejected.get(0);
            assertEquals(400, rejectedResponse.status().code());

            asyncCallback.get(0).accept();

            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertTrue(drainQueue(pipe.channelOutbound()).isEmpty());

            assertTrue(receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI)).isEmpty());
            asyncCallback.get(1).accept();

            assertTrue(waitUntil(() -> WebSocketUtils.isReady(pipe.channel()), 1000L));
            assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000L));
            List<Object> success = drainQueue(pipe.channelOutbound());
            HttpResponse successResponse = (HttpResponse) success.get(0);
            assertEquals(101, successResponse.status().code());
        });
    }

    @Test
    public void lateRejectionCannotResolveTheNextAuthorizationOnTheSameConnection() throws Throwable {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        try (NetManager neta = new NetManager(config)) {
            List<WebSocketHandshakeCallback> attempts = new ArrayList<>();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                WebSocketHandshakeAuthorizer authorizer = (scope, request, callback) -> attempts.add(callback);
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, authorizer));
            }, VrtSoConfig.asServer());

            // 额外输入会中止第一次授权，但应用仍可持有旧回调。
            assertTrue(receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI)).isEmpty());
            assertTrue(receiveAndIntBound(pipe, new DefaultHttpByteBuf(ascii("abc"))).isEmpty());
            assertTrue(waitUntil(() -> pipe.channelOutbound().size() == 3, 1000L));
            List<Object> rejected = drainQueue(pipe.channelOutbound());
            try {
                assertEquals(400, assertInstanceOf(HttpResponse.class, rejected.get(0)).status().code());
            } finally {
                free(rejected);
            }

            // 单工作线程按提交顺序处理旧拒绝和新接受。
            assertTrue(receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI)).isEmpty());
            assertEquals(2, attempts.size());
            attempts.get(0).reject();
            attempts.get(1).accept();

            assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000L));
            List<Object> response = drainQueue(pipe.channelOutbound());
            try {
                assertEquals(3, response.size());
                assertEquals(101, assertInstanceOf(HttpResponse.class, response.get(0)).status().code());
                assertTrue(waitUntil(() -> WebSocketUtils.isReady(pipe.channel()), 1000L));
            } finally {
                free(response);
            }
        }
    }

    @Test
    public void testClientValid101ResponseCreatesReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asClient());

            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
            request.streamId(11);
            String wsKey = request.getString(HttpHeaderNames.SEC_WEBSOCKET_KEY);
            sendAndOutBound(pipe, request);

            DefaultFullHttpResponse response = newUpgradeResponse(wsKey);
            List<HttpObject> inbound = receiveAndIntBound(pipe, response);
            WebSocketHandshakeEvent handshakeEvent = handshakeEvent(pipe.channelEvents());

            assertTrue(inbound.isEmpty());
            assertTrue(waitUntil(() -> WebSocketUtils.isReady(pipe.channel()), 1000L));
            assertNotNull(handshakeEvent);
            assertTrue(handshakeEvent.isClient());
            assertEquals(WebSocketVersion.V13.code(), handshakeEvent.version());
            assertEquals("/chat", handshakeEvent.requestPath());
            assertEquals(WebSocketVersion.V13.code(), WebSocketRegistry.resolve(pipe.channel()).version());
            assertEquals("/chat", WebSocketRegistry.resolve(pipe.channel()).requestPath());
        });
    }

    @Test
    public void testClientRejectsNon101ResponseWithoutReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asClient());

            sendAndOutBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.FORBIDDEN);
            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
            List<HttpObject> inbound = receiveAndIntBound(pipe, response);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertTrue(pipe.channel().isClose());
        });
    }

    @Test
    public void testClientRejectsUnexpectedAcceptKeyWithoutReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asClient());

            sendAndOutBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            DefaultFullHttpResponse response = newUpgradeResponse("another-key==");
            List<HttpObject> inbound = receiveAndIntBound(pipe, response);

            assertTrue(inbound.isEmpty());
            assertNull(WebSocketRegistry.resolve(pipe.channel()));
            assertTrue(pipe.channel().isClose());
        });
    }

    @Test
    public void testLinkedClientAndServerPipesBothCreateReadyContext() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, clientCtx -> {
                clientCtx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13));
            }, serverCtx -> {
                serverCtx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13));
            }, VrtTransfer.direct());

            FullHttpRequest request = WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "graphql-ws");
            request.scheme("http");
            pipe.client().sendData(request).get();

            assertTrue(waitUntil(() -> WebSocketUtils.isReady(pipe.client()) && WebSocketUtils.isReady(pipe.server()), 1000L));
            assertTrue(drainQueue(pipe.serverInbound()).isEmpty());
            assertTrue(drainQueue(pipe.clientInbound()).isEmpty());
            assertEquals("/chat", WebSocketRegistry.resolve(pipe.server()).requestPath());
            assertEquals("/chat", WebSocketRegistry.resolve(pipe.client()).requestPath());
            for (WebSocketContext context : new WebSocketContext[] { WebSocketRegistry.resolve(pipe.server()), WebSocketRegistry.resolve(pipe.client()) }) {
                assertEquals(HttpMethod.GET, context.requestMethod());
                assertEquals(HttpVersion.HTTP_1_1, context.requestProtocolVersion());
                assertEquals("http", context.requestScheme());
            }
        });
    }

    @Test
    public void testServerReadyContextIsRemovedFromRegistryWhenChannelCloses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13)), VrtSoConfig.asServer());

            List<HttpObject> inbound = receiveAndIntBound(pipe, WebSocketUtils.createHandshake(WebSocketVersion.V13, WS_URI));
            assertTrue(inbound.isEmpty());
            assertTrue(WebSocketUtils.isReady(pipe.channel()));
            assertNotNull(WebSocketRegistry.resolve(pipe.channel()));

            pipe.channel().close();

            // The pipeline executor removes the registry entry after the channel marks itself closed.
            assertTrue(waitUntil(() -> WebSocketRegistry.resolve(pipe.channel()) == null, 1000L));
            assertTrue(pipe.channel().isClose());
        });
    }
}
