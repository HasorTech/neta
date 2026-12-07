/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.real.websocket;
import java.io.Closeable;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.*;
import okio.ByteString;
import static org.junit.jupiter.api.Assertions.*;

public class OkHttpWebSocketClientHarness implements Closeable {
    private final OkHttpClient               client;
    private final WebSocket                  webSocket;
    private final CountDownLatch             openLatch   = new CountDownLatch(1);
    private final AtomicReference<Throwable> failure     = new AtomicReference<>();
    private final BlockingQueue<String>      textQueue   = new LinkedBlockingQueue<>();
    private final BlockingQueue<ByteString>  binaryQueue = new LinkedBlockingQueue<>();

    public static OkHttpWebSocketClientHarness connect(int port, String path) {
        return new OkHttpWebSocketClientHarness(port, path);
    }

    private OkHttpWebSocketClientHarness(int port, String path) {
        this.client = new OkHttpClient.Builder()//
                .connectTimeout(5, TimeUnit.SECONDS)//
                .readTimeout(5, TimeUnit.SECONDS)   //
                .writeTimeout(5, TimeUnit.SECONDS)  //
                .build();

        Request request = new Request.Builder().url("ws://127.0.0.1:" + port + path).build();
        this.webSocket = this.client.newWebSocket(request, new WebSocketListener() {
            @Override
            public void onOpen(WebSocket webSocket, Response response) {
                openLatch.countDown();
            }

            @Override
            public void onMessage(WebSocket webSocket, String text) {
                textQueue.offer(text);
            }

            @Override
            public void onMessage(WebSocket webSocket, ByteString bytes) {
                binaryQueue.offer(bytes);
            }

            @Override
            public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                failure.set(t);
                openLatch.countDown();
            }
        });
    }

    public void awaitOpen() throws Exception {
        assertTrue(this.openLatch.await(5, TimeUnit.SECONDS));
        assertNull(this.failure.get());
    }

    public void sendText(String text) {
        assertTrue(this.webSocket.send(text));
    }

    public void sendBinary(String text) {
        assertTrue(this.webSocket.send(ByteString.encodeUtf8(text)));
    }

    public String awaitText() throws Exception {
        String result = this.textQueue.poll(5, TimeUnit.SECONDS);
        assertNull(this.failure.get());
        assertNotNull(result);
        return result;
    }

    public ByteString awaitBinary() throws Exception {
        ByteString result = this.binaryQueue.poll(5, TimeUnit.SECONDS);
        assertNull(this.failure.get());
        assertNotNull(result);
        return result;
    }

    @Override
    public void close() {
        this.webSocket.cancel();
        this.client.dispatcher().executorService().shutdownNow();
        this.client.connectionPool().evictAll();
    }
}
