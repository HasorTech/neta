/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.TransportTaskShutdown;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import net.hasor.nhttp.server.internal.DefaultWebSocketSession;
import okhttp3.*;
import okio.ByteString;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

/** Verifies resource ownership after a real HTTP upgrade, not WebSocket feature completeness. */

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class UpgradeFrameOwnershipInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public UpgradeFrameOwnershipInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeUpgradeTextBinaryAndCloseReturnAllNetaAllocations() throws Exception {
        verifyNativeUpgradeOwnership(CloseMode.PEER_CLOSE);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportCloseInsidePeerCloseCallbackReleasesTheReply() throws Exception {
        verifyNativeUpgradeOwnership(CloseMode.FORCE_IN_CALLBACK);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stoppedProtocolTasksStillAllowPeerCloseReplyAndReleaseFrame() throws Exception {
        verifyNativeUpgradeOwnership(CloseMode.STOPPED_TASKS);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedApplicationDrainClosesTransportAndReleasesFrame() throws Exception {
        verifyNativeUpgradeOwnership(CloseMode.REJECTED_APPLICATION_DRAIN);
    }

    private enum CloseMode {
        PEER_CLOSE,
        FORCE_IN_CALLBACK,
        STOPPED_TASKS,
        REJECTED_APPLICATION_DRAIN
    }

    private void verifyNativeUpgradeOwnership(CloseMode mode) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetaHttpServer server = new NetaHttpServer();
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        CompletableFuture<Void> receivedClose = new CompletableFuture<>();
        AtomicBoolean drainAttempted = new AtomicBoolean();
        CompletableFuture<Boolean> applicationClosed = new CompletableFuture<>();

        server.addWebSocket("/ownership", new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String text) {
                try {
                    session.sendText(text);
                    if (drainAttempted.get()) {
                        applicationClosed.complete(!session.isOpen());
                    }
                } catch (IOException error) {
                    failure.complete(error);
                    applicationClosed.completeExceptionally(error);
                }
            }

            @Override
            public void onMessage(WebSocketSession session, byte[] data) {
                try {
                    session.sendBinary(data);
                } catch (IOException error) {
                    failure.complete(error);
                }
            }

            @Override
            public void onError(WebSocketSession session, Throwable error) {
                failure.complete(error);
            }

            @Override
            public void onClose(WebSocketSession session, int code, String reason) {
                int expectedCode = mode == CloseMode.REJECTED_APPLICATION_DRAIN ? 1006 : 1000;
                String expectedReason = mode == CloseMode.REJECTED_APPLICATION_DRAIN ? "" : "verified";
                if (code == expectedCode && StringUtils.equals(expectedReason, reason)) {
                    receivedClose.complete(null);
                } else {
                    receivedClose.completeExceptionally(new AssertionError("unexpected close: " + code + " " + reason));
                }
                if (mode == CloseMode.FORCE_IN_CALLBACK) {
                    ((DefaultWebSocketSession) session).getChannel().closeNow();
                }
            }
        });

        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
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
        CompletableFuture<Void> opened = new CompletableFuture<>();
        CompletableFuture<Boolean> closed = new CompletableFuture<>();
        LinkedBlockingQueue<String> texts = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<ByteString> binaries = new LinkedBlockingQueue<>();

        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            socket = client.newWebSocket(new Request.Builder().url((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/ownership").build(), new WebSocketListener() {
                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    if (secure && !StringUtils.equals(transport, response.handshake().tlsVersion().javaName())) {
                        opened.completeExceptionally(new AssertionError("unexpected negotiated TLS version"));
                    } else {
                        opened.complete(null);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    texts.add(text);
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString data) {
                    binaries.add(data);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    if (code == 1000 && StringUtils.equals(reason, "verified")) {
                        closed.complete(true);
                    } else {
                        closed.completeExceptionally(new AssertionError("unexpected close: " + code + " " + reason));
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable error, Response response) {
                    boolean forced = mode == CloseMode.FORCE_IN_CALLBACK && receivedClose.isDone();
                    if (forced || drainAttempted.get()) {
                        closed.complete(false);
                        return;
                    }

                    failure.complete(error);
                    opened.completeExceptionally(error);
                    closed.completeExceptionally(error);
                }
            });
            opened.get(5, TimeUnit.SECONDS);
            for (int i = 0; i < 3; i++) {
                String text = "message-" + i;
                ByteString data = ByteString.of(new byte[] { 0, (byte) i, (byte) 255 });
                assertTrue(socket.send(text));
                assertTrue(socket.send(data));
                assertEquals(text, texts.poll(5, TimeUnit.SECONDS));
                assertEquals(data, binaries.poll(5, TimeUnit.SECONDS));
            }

            if (mode == CloseMode.STOPPED_TASKS || mode == CloseMode.REJECTED_APPLICATION_DRAIN) {
                TransportTaskShutdown.stop(server.getNetManager().getContext());
            }
            if (mode == CloseMode.REJECTED_APPLICATION_DRAIN) {
                drainAttempted.set(true);
                assertTrue(socket.send("rejected echo"));
                assertTrue(applicationClosed.get(5, TimeUnit.SECONDS), "rejected task left the application session open");
            } else {
                assertTrue(socket.close(1000, "verified"));
            }

            assertEquals(mode == CloseMode.PEER_CLOSE || mode == CloseMode.STOPPED_TASKS, closed.get(5, TimeUnit.SECONDS));
            assertTrue(texts.isEmpty(), "a rejected application echo reached the peer");
            receivedClose.get(5, TimeUnit.SECONDS);
            assertNull(failure.getNow(null));
        } finally {
            if (socket != null) {
                socket.cancel();
            }
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            server.stop();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline && (metric.totalActiveAllocations() != allocations || metric.totalActiveBytes() != bytes)) {
            Thread.sleep(10);
        }

        assertEquals(allocations, metric.totalActiveAllocations(), "upgraded connection retained Neta allocations");
        assertEquals(bytes, metric.totalActiveBytes(), "upgraded connection retained Neta bytes");
    }
}
