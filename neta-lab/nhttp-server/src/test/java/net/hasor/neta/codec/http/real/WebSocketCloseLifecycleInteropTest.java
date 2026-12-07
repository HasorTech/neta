/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.lang.ref.WeakReference;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import net.hasor.nhttp.server.internal.DefaultWebSocketSession;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class WebSocketCloseLifecycleInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public WebSocketCloseLifecycleInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void abruptPeerDisconnectNotifiesApplicationExactlyOnce() throws Exception {
        verify("abort");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseNotifiesAnAlreadyClosedSessionExactlyOnce() throws Exception {
        verify("normal");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeCallbackExceptionCannotPreventTheCloseReply() throws Exception {
        verify("exception");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeAndErrorCallbackErrorsCannotPreventTheCloseReply() throws Exception {
        verify("error");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverInitiatedCloseWaitsForThePeerAcknowledgment() throws Exception {
        verify("server");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void missingPeerAcknowledgmentExpiresWithoutASecondCloseCallback() throws Exception {
        verify("timeout");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalClosePreservesAcceptedCallbackMessage() throws Exception {
        verify("ordered");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseDiscardsQueuedApplicationOutput() throws Exception {
        verify("peer-queued");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerCloseUnregistersWithoutWatchdogProgress() throws Exception {
        verify("normal", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void disconnectedPeerUnregistersWithoutWatchdogProgress() throws Exception {
        verify("abort", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingObserversCannotRetainTerminalRegistration() throws Exception {
        verify("error", true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingRegistrationSurvivesUntilPeerAcknowledgment() throws Exception {
        verify("server", true);
    }

    private void verify(String mode) throws Exception {
        verify(mode, false);
    }

    private void verify(String mode, boolean verifyRegistry) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        CompletableFuture<WeakReference<WebSocketSession>> opened = new CompletableFuture<>();
        CompletableFuture<Integer> observedCode = new CompletableFuture<>();
        CompletableFuture<Boolean> observedOpen = new CompletableFuture<>();
        CompletableFuture<String> observedReason = new CompletableFuture<>();
        CompletableFuture<Void> clientOpen = new CompletableFuture<>();
        CompletableFuture<Integer> clientClosed = new CompletableFuture<>();
        CompletableFuture<Integer> clientClosing = new CompletableFuture<>();
        CompletableFuture<String> clientMessage = new CompletableFuture<>();
        CountDownLatch queued = new CountDownLatch(1);
        java.util.concurrent.LinkedBlockingQueue<String> wireOrder = new java.util.concurrent.LinkedBlockingQueue<>();
        CountDownLatch replyAllowed = new CountDownLatch(1);
        AtomicInteger callbacks = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer();
        if (StringUtils.equals(mode, "timeout")) {
            server.webSocketCloseTimeout(500);
        }

        server.addWebSocket("/close", new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.complete(new WeakReference<>(session));
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                    queued.countDown();
                } catch (java.io.IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                callbacks.incrementAndGet();
                observedOpen.complete(session.isOpen());
                observedCode.complete(code);
                observedReason.complete(reason);
                if (StringUtils.equals(mode, "exception")) {
                    throw new IllegalStateException("close observer failure");
                }
                if (StringUtils.equals(mode, "error")) {
                    throw new AssertionError("close observer error");
                }
            }

            @Override
            public void onError(WebSocketSession session, Throwable failure) {
                if (StringUtils.equals(mode, "error")) {
                    throw new AssertionError("error observer error");
                }
            }
        });

        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).writeTimeout(5, TimeUnit.SECONDS);
        if (secure) {
            builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(this.transport)).build()));
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            config.setProtocols(new String[] { this.transport });
            server.ssl(config);
        }
        OkHttpClient client = builder.build();
        WebSocket socket = null;
        ServerWatchdogGate watchdog = null;

        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            if (verifyRegistry) {
                watchdog = new ServerWatchdogGate(listener);
            }
            Request request = new Request.Builder().url((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/close").build();
            socket = client.newWebSocket(request, new WebSocketListener() {
                @Override
                public void onOpen(WebSocket websocket, Response response) {
                    clientOpen.complete(null);
                }

                @Override
                public void onClosed(WebSocket websocket, int code, String reason) {
                    clientClosed.complete(code);
                }

                @Override
                public void onMessage(WebSocket websocket, String message) {
                    wireOrder.add("message");
                    clientMessage.complete(message);
                }

                @Override
                public void onClosing(WebSocket websocket, int code, String reason) {
                    wireOrder.add("close");
                    clientClosing.complete(code);
                    if (StringUtils.equals(mode, "ordered")) {
                        websocket.close(code, "peer reply");
                    }
                    if (StringUtils.equals(mode, "server")) {
                        try {
                            if (!replyAllowed.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("reply gate expired");
                            }
                            websocket.close(code, "peer reply");
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            clientClosed.completeExceptionally(failure);
                        }
                    }
                }

                @Override
                public void onFailure(WebSocket websocket, Throwable failure, Response response) {
                    clientOpen.completeExceptionally(failure);
                    clientClosed.completeExceptionally(failure);
                }
            });
            clientOpen.get(5, TimeUnit.SECONDS);

            WeakReference<WebSocketSession> sessionRef = opened.get(5, TimeUnit.SECONDS);
            WebSocketSession session = sessionRef.get();
            assertNotNull(session);
            CompletableFuture<Void> transportClosed = new CompletableFuture<>();
            if (watchdog != null) {
                ((DefaultWebSocketSession) session).getChannel().onClose(channel -> transportClosed.complete(null));
            }

            if (StringUtils.equals(mode, "peer-queued")) {
                try (WebSocketTaskGate gate = new WebSocketTaskGate(session)) {
                    assertTrue(socket.send("queued-before-close"));
                    assertTrue(queued.await(3, TimeUnit.SECONDS));
                    assertTrue(socket.close(1000, "peer finished"));
                    assertEquals(Integer.valueOf(1000), clientClosed.get(5, TimeUnit.SECONDS));
                    assertFalse(clientMessage.isDone(), "unsent application output must not follow CLOSE");
                }
                WebSocketTaskGate.awaitQueuedTasks(session);
            } else if (StringUtils.equals(mode, "ordered")) {
                try (WebSocketTaskGate gate = new WebSocketTaskGate(session)) {
                    assertTrue(socket.send("before-close"));
                    assertTrue(queued.await(3, TimeUnit.SECONDS));
                    session.close(1000, "done");
                }
                assertEquals("before-close", clientMessage.get(5, TimeUnit.SECONDS));
                assertEquals(Integer.valueOf(1000), clientClosed.get(5, TimeUnit.SECONDS));
                assertEquals("message", wireOrder.poll());
                assertEquals("close", wireOrder.poll());
                assertTrue(wireOrder.isEmpty());
            } else if (StringUtils.equals(mode, "timeout")) {
                session.close(1001, "deadline");
                session.close(1000, "duplicate");

                WebSocketSession closingSession = session;
                assertThrows(java.io.IOException.class, () -> closingSession.sendText("after close"));
                assertEquals(Integer.valueOf(1001), clientClosing.get(5, TimeUnit.SECONDS));
                assertEquals(Integer.valueOf(1006), observedCode.get(5, TimeUnit.SECONDS));
                assertFalse(observedOpen.get(5, TimeUnit.SECONDS));
                server.stop();
                assertEquals(1, callbacks.get());
                return;
            } else if (StringUtils.equals(mode, "server")) {
                session.close(1001, "server finished");
                assertEquals(Integer.valueOf(1001), clientClosing.get(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> observedCode.get(200, TimeUnit.MILLISECONDS), "transport must wait for the peer CLOSE response");
                replyAllowed.countDown();
                assertEquals(Integer.valueOf(1001), clientClosed.get(5, TimeUnit.SECONDS));
            } else if (StringUtils.equals(mode, "abort")) {
                socket.cancel();
            } else {
                assertTrue(socket.close(1000, "peer finished"));
                assertEquals(Integer.valueOf(1000), clientClosed.get(5, TimeUnit.SECONDS));
            }

            assertEquals(Integer.valueOf(StringUtils.equals(mode, "abort") ? 1006 : StringUtils.equals(mode, "server") ? 1001 : 1000), observedCode.get(5, TimeUnit.SECONDS));
            assertFalse(observedOpen.get(5, TimeUnit.SECONDS), "application close callback must observe a closed session");
            assertEquals(StringUtils.equals(mode, "abort") ? "" : StringUtils.equals(mode, "server") || StringUtils.equals(mode, "ordered") ? "peer reply" : "peer finished", observedReason.get(5, TimeUnit.SECONDS));
            assertFalse(session.isOpen());

            if (watchdog != null) {
                transportClosed.get(5, TimeUnit.SECONDS);
                // Drop the test's strong reference before observing the server's ownership.
                session = null;
                watchdog.awaitReleased(sessionRef);
                watchdog.close();
                watchdog = null;
            }
            server.stop();
            assertEquals(1, callbacks.get(), "close notification survives transport teardown without duplication");
        } finally {
            replyAllowed.countDown();
            try {
                if (watchdog != null) {
                    watchdog.close();
                }
            } finally {
                if (socket != null) {
                    socket.cancel();
                }
                client.dispatcher().cancelAll();
                client.connectionPool().evictAll();
                client.dispatcher().executorService().shutdownNow();
                server.stop();
            }
        }
    }
}
