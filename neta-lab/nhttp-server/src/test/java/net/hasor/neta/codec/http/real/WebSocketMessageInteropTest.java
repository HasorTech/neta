/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class WebSocketMessageInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public WebSocketMessageInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkCompleteTextMessageRemainsUsable() throws Exception {
        verify(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkTextFragmentsWaitForCompletionWhilePingProgresses() throws Exception {
        verify(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkBinaryFragmentsWaitForCompletionWhilePingProgresses() throws Exception {
        verify(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredTextLimitAcceptsExactUtf8Bytes() throws Exception {
        verify(false, true, 7, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredTextLimitRejectsOneExcessByte() throws Exception {
        verify(false, true, 6, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredBinaryLimitAcceptsExactBytes() throws Exception {
        verify(true, true, 4, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredBinaryLimitRejectsOneExcessByte() throws Exception {
        verify(true, true, 3, true);
    }

    private void verify(boolean binary, boolean fragmented) throws Exception {
        verify(binary, fragmented, 1024 * 1024, false);
    }

    private void verify(boolean binary, boolean fragmented, int limit, boolean rejected) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        AtomicInteger deliveries = new AtomicInteger();
        CompletableFuture<WebSocketSession> opened = new CompletableFuture<>();
        CompletableFuture<byte[]> pong = new CompletableFuture<>();
        CompletableFuture<Integer> closed = new CompletableFuture<>();
        CompletableFuture<Throwable> peerFailure = new CompletableFuture<>();
        LinkedBlockingQueue<String> texts = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<byte[]> binaries = new LinkedBlockingQueue<>();
        NetaHttpServer server = new NetaHttpServer().maxWebSocketMessageLength(limit);

        server.addWebSocket("/message", new WebSocketHandler() {
            @Override
            public void onOpen(WebSocketSession session) {
                opened.complete(session);
            }

            @Override
            public void onMessage(WebSocketSession session, String message) {
                deliveries.incrementAndGet();
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void onMessage(WebSocketSession session, byte[] message) {
                deliveries.incrementAndGet();
                try {
                    session.sendBinary(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        });
        ExecutorService executor = Executors.newCachedThreadPool();
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).executor(executor);

        if (secure) {
            SSLParameters parameters = new SSLParameters();
            parameters.setProtocols(new String[] { this.transport });
            builder.sslContext(tls.client).sslParameters(parameters);
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            config.setProtocols(new String[] { this.transport });
            server.ssl(config);
        }
        WebSocket socket = null;

        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            URI uri = URI.create((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/message");
            socket = builder.build().newWebSocketBuilder().buildAsync(uri, new WebSocket.Listener() {
                private final StringBuilder                 text  = new StringBuilder();
                private final java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();

                @Override
                public void onOpen(WebSocket websocket) {
                    websocket.request(1);
                }

                @Override
                public CompletionStage<?> onText(WebSocket websocket, CharSequence data, boolean last) {
                    this.text.append(data);
                    if (last) {
                        texts.add(this.text.toString());
                        this.text.setLength(0);
                    }
                    websocket.request(1);
                    return null;
                }

                @Override
                public CompletionStage<?> onBinary(WebSocket websocket, ByteBuffer data, boolean last) {
                    this.bytes.writeBytes(copy(data));
                    if (last) {
                        binaries.add(this.bytes.toByteArray());
                        this.bytes.reset();
                    }
                    websocket.request(1);
                    return null;
                }

                @Override
                public CompletionStage<?> onPong(WebSocket websocket, ByteBuffer data) {
                    pong.complete(copy(data));
                    websocket.request(1);
                    return null;
                }

                @Override
                public CompletionStage<?> onClose(WebSocket websocket, int code, String reason) {
                    closed.complete(code);
                    return null;
                }

                @Override
                public void onError(WebSocket websocket, Throwable failure) {
                    peerFailure.complete(failure);
                    pong.completeExceptionally(failure);
                    closed.completeExceptionally(failure);
                }
            }).get(5, TimeUnit.SECONDS);
            assertEquals(secure, opened.get(5, TimeUnit.SECONDS).getUpgradeRequest().isSecure());

            if (binary) {
                socket.sendBinary(ByteBuffer.wrap(new byte[] { 0, (byte) 255 }), !fragmented).get(5, TimeUnit.SECONDS);
            } else {
                socket.sendText("\u4f60", !fragmented).get(5, TimeUnit.SECONDS);
            }
            if (fragmented) {
                socket.sendPing(ByteBuffer.wrap(new byte[] { 42, 0, (byte) 255 })).get(5, TimeUnit.SECONDS);
                assertArrayEquals(new byte[] { 42, 0, (byte) 255 }, pong.get(5, TimeUnit.SECONDS));
                assertEquals(0, deliveries.get(), "an unfinished message must not reach the complete-message callback");
                if (binary) {
                    socket.sendBinary(ByteBuffer.wrap(new byte[] { 1, 2 }), true).get(5, TimeUnit.SECONDS);
                } else {
                    socket.sendText("\ud83d\ude80", true).get(5, TimeUnit.SECONDS);
                }
            }

            if (rejected) {
                assertEquals(Integer.valueOf(1009), closed.get(5, TimeUnit.SECONDS));
                assertEquals(0, deliveries.get(), "oversized messages must not reach application");
                assertTrue(texts.isEmpty());
                assertTrue(binaries.isEmpty());
                return;
            }

            if (binary) {
                assertArrayEquals(new byte[] { 0, (byte) 255, 1, 2 }, binaries.poll(5, TimeUnit.SECONDS));
            } else {
                assertEquals(fragmented ? "\u4f60\ud83d\ude80" : "\u4f60", texts.poll(5, TimeUnit.SECONDS));
            }
            assertEquals(1, deliveries.get());
            socket.sendClose(1000, "verified").get(5, TimeUnit.SECONDS);

            assertEquals(Integer.valueOf(1000), closed.get(5, TimeUnit.SECONDS));
            assertFalse(peerFailure.isDone(), "peer failed");
        } finally {
            if (socket != null) {
                socket.abort();
            }
            server.stop();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static byte[] copy(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
