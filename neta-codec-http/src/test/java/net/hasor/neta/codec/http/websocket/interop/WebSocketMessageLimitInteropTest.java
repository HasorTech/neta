/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.*;
import javax.net.ssl.SSLParameters;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},aggregate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class WebSocketMessageLimitInteropTest {
    private long activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "connection-owned buffers must be released after shutdown");
    }

    private static InteropTls tls;
    private final  String     transport;
    private final  boolean    aggregate;

    public static Collection<Object[]> modes() {
        Collection<Object[]> modes = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean aggregate : new boolean[] { false, true })
                modes.add(new Object[] { transport, aggregate });
        }

        return modes;
    }

    public WebSocketMessageLimitInteropTest(String transport, boolean aggregate) {
        this.transport = transport;
        this.aggregate = aggregate;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeTextFinalFragmentOverLimitClosesWith1009() throws Exception {
        verify(true, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeBinaryIntermediateFragmentOverLimitClosesWith1009() throws Exception {
        verify(false, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeTextExactLimitAllowsFollowingMessage() throws Exception {
        verify(true, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeBinaryExactLimitAllowsFollowingMessage() throws Exception {
        verify(false, false, true);
    }

    private void verify(boolean text, boolean excess, boolean finalFragment) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetManager manager = new NetManager();
        ExecutorService executor = Executors.newCachedThreadPool();
        LinkedBlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        CompletableFuture<Integer> closed = new CompletableFuture<>();
        CompletableFuture<Void> pong = new CompletableFuture<>();
        HttpClient.Builder builder = HttpClient.newBuilder().executor(executor).connectTimeout(Duration.ofSeconds(5));
        if (secure) {
            SSLParameters parameters = new SSLParameters();
            parameters.setProtocols(new String[] { this.transport });
            builder.sslContext(tls.clientContext).sslParameters(parameters);
        }
        WebSocket socket = null;
        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    SslConfig config = tls.netaConfig(true);
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", new SslDuplex(config));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13));
                ctx.addLast("frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                ctx.addLast("messages", new WebSocketMessageDuplex(aggregate, 5));
                ctx.addLastDecoder("application", new ProtoHandler<WebSocketMessage, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
                        WebSocketMessage message;
                        while ((message = src.takeMessage()) != null) {
                            try {
                                received.add(message.content().readableBytes());
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            socket = builder.build().newWebSocketBuilder().buildAsync(URI.create((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/limits"), new WebSocket.Listener() {
                @Override
                public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
                    if (message.remaining() == 6) {
                        pong.complete(null);
                    } else {
                        pong.completeExceptionally(new AssertionError("PING payload was not preserved"));
                    }
                    webSocket.request(1);
                    return null;
                }

                @Override
                public CompletionStage<?> onClose(WebSocket webSocket, int status, String reason) {
                    closed.complete(status);
                    return null;
                }

                @Override
                public void onError(WebSocket webSocket, Throwable error) {
                    closed.completeExceptionally(error);
                    pong.completeExceptionally(error);
                }
            }).get(5, TimeUnit.SECONDS);
            send(socket, text, 2, false);
            // A control frame must neither consume nor reset the fragmented-message byte budget.
            socket.sendPing(ByteBuffer.wrap(new byte[6])).get(5, TimeUnit.SECONDS);
            pong.get(5, TimeUnit.SECONDS);
            if (!this.aggregate) {
                assertEquals(Integer.valueOf(2), received.poll(5, TimeUnit.SECONDS));
            }
            send(socket, text, excess ? 4 : 3, finalFragment);
            if (excess) {
                assertEquals(Integer.valueOf(WebSocketCode.MESSAGE_TOO_BIG), closed.get(5, TimeUnit.SECONDS));
                assertTrue(received.isEmpty(), "the rejected fragment must not reach the application");
            } else {
                assertEquals(Integer.valueOf(this.aggregate ? 5 : 3), received.poll(5, TimeUnit.SECONDS));
                send(socket, text, 5, true);

                assertEquals(Integer.valueOf(5), received.poll(5, TimeUnit.SECONDS));
                assertFalse(closed.isDone(), "completed messages must reset their budget");
            }
        } finally {
            if (socket != null) {
                socket.abort();
            }
            manager.shutdown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void send(WebSocket socket, boolean text, int size, boolean last) throws Exception {
        if (text) {
            socket.sendText("x".repeat(size), last).get(5, TimeUnit.SECONDS);
        } else {
            socket.sendBinary(ByteBuffer.wrap(new byte[size]), last).get(5, TimeUnit.SECONDS);
        }
    }
}
