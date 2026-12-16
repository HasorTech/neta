/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.websocket;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketFrameDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketMessageDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketServerHandshakeDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import net.hasor.nhttp.client.ClientTestSupport;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.WebSocket;
import net.hasor.nhttp.client.WebSocketListener;
import net.hasor.nhttp.request.Request;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

/**
 * WebSocket integration tests for the new client API.
 */
public class WebSocketClientTest extends ClientTestSupport {
    private NetaHttpServer server;
    private HttpClient     client;
    private int            port;

    @BeforeEach
    public void setUp() throws Exception {
        this.port = findFreePort();
        this.server = new NetaHttpServer();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (this.client != null) {
            this.client.close();
        }
        if (this.server != null) {
            this.server.stop();
        }
    }

    @Test
    @Timeout(20)
    public void appliesRefererRulesToPlaintextWebSocketHandshakes() throws Exception {
        LinkedBlockingQueue<List<String>> receivedReferers = new LinkedBlockingQueue<>();
        NetManager peer = new NetManager();
        this.client = HttpClient.newBuilder().connectTimeout(4000).webSocketOpenTimeout(4000).build();
        try {
            NetListen listener = peer.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("ws-handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13, (scope, request, reply) -> {
                    receivedReferers.add(List.copyOf(request.headers().getValues(HttpHeaderNames.REFERER)));
                    reply.accept();
                }));
                ctx.addLast("ws-frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                ctx.addLast("ws-messages", new WebSocketMessageDuplex());
            }, TcpProvider.newConfig());

            String url = "ws://127.0.0.1:" + listener.getListenPort() + "/ws/referer";
            for (String referer : List.of("/before#private", "https://example.test/before#private", "https://marker@example.test/", "//marker@example.test/")) {
                Request request = new Request.Builder().url(url).header("ReFeReR", referer).build();
                Throwable error = assertThrows(ExecutionException.class, () -> {
                    try (WebSocket opened = this.client.openWebSocket(request, null).get(4, TimeUnit.SECONDS)) {
                        assertTrue(opened.isOpen());
                    }
                }).getCause();
                assertInstanceOf(IOException.class, error);
                assertTrue(StringUtils.startsWith(error.getMessage(), "Referer must not contain"), error.toString());
                assertTrue(receivedReferers.isEmpty());
            }

            for (String referer : List.of("HtTpS://example.test/before", "WSS://example.test/before")) {
                Request request = new Request.Builder().url(url).header("ReFeReR", referer).build();
                try (WebSocket opened = this.client.openWebSocket(request, null).get(4, TimeUnit.SECONDS)) {
                    assertTrue(opened.isOpen());
                    assertEquals(List.of(), receivedReferers.poll(4, TimeUnit.SECONDS), referer);
                    assertEquals(referer, request.header(HttpHeaderNames.REFERER));
                }
            }

            for (String referer : List.of("about:blank", "../before%23fragment?q=@query%40value", "//example.test/before", "http://example.test/before")) {
                Request request = new Request.Builder().url(url).header("ReFeReR", referer).build();
                try (WebSocket opened = this.client.openWebSocket(request, null).get(4, TimeUnit.SECONDS)) {
                    assertTrue(opened.isOpen());
                    assertEquals(List.of(referer), receivedReferers.poll(4, TimeUnit.SECONDS));
                }
            }
        } finally {
            peer.shutdown();
        }
    }

    @Test
    public void testOpenSendReceiveAndClose() throws Exception {
        this.server.addWebSocket("/ws/echo", new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText("echo:" + message);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        });
        this.server.start(this.port);
        waitForServer();

        this.client = HttpClient.newBuilder().connectTimeout(5_000).readTimeout(5_000).writeTimeout(5_000).webSocketOpenTimeout(5_000).callTimeout(5_000).build();

        CountDownLatch messageLatch = new CountDownLatch(1);
        CountDownLatch closeLatch = new CountDownLatch(1);
        List<String> messages = new CopyOnWriteArrayList<String>();
        AtomicReference<Throwable> errorRef = new AtomicReference<Throwable>();

        Request request = new Request.Builder().url("ws://127.0.0.1:" + this.port + "/ws/echo").get().build();
        Future<WebSocket> future = this.client.openWebSocket(request, new WebSocketListener() {
            @Override
            public void onText(WebSocket webSocket, String message) {
                messages.add(message);
                messageLatch.countDown();
            }

            @Override
            public void onClosed(WebSocket webSocket, int statusCode, String reason) {
                closeLatch.countDown();
            }

            @Override
            public void onFailure(WebSocket webSocket, Throwable error) {
                errorRef.set(error);
                while (messageLatch.getCount() > 0) {
                    messageLatch.countDown();
                }
                closeLatch.countDown();
            }
        });

        WebSocket webSocket = future.get(5, TimeUnit.SECONDS);
        assertTrue(webSocket.isOpen());
        assertEquals(request, webSocket.request());

        webSocket.sendText("hello");

        assertTrue(messageLatch.await(5, TimeUnit.SECONDS));
        assertEquals(1, messages.size());
        assertEquals("echo:hello", messages.get(0));

        webSocket.close(1000, "test done");

        assertTrue(closeLatch.await(5, TimeUnit.SECONDS));
        assertFalse(webSocket.isOpen());
        assertNull(errorRef.get(), String.valueOf(errorRef.get()));
    }
}
