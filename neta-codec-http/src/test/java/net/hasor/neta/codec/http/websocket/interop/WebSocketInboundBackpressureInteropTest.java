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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import javax.net.ssl.SSLParameters;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpByteBuf;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.TestReceiveEvent;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("transports")
public class WebSocketInboundBackpressureInteropTest {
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

    public static Collection<Object[]> transports() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public WebSocketInboundBackpressureInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkMessagesSurviveOneSlotRecovery() throws Exception {
        verify(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkFragmentsSurviveOneSlotRecovery() throws Exception {
        verify(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedInboundReleasesAllPayloads() throws Exception {
        verify(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkFramesSurviveOneDecodedOutputSlot() throws Exception {
        verify(false, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeJdkFragmentsSurviveOneDecodedOutputSlot() throws Exception {
        verify(true, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedDecodedOutputReleasesFrames() throws Exception {
        verify(true, true, true);
    }

    private void verify(boolean fragmented, boolean closeBlocked) throws Exception {
        verify(fragmented, closeBlocked, false);
    }

    private void verify(boolean fragmented, boolean closeBlocked, boolean frameOutput) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetManager manager = new NetManager();
        ExecutorService executor = Executors.newCachedThreadPool();
        CompletableFuture<ProtoContext> accepted = new CompletableFuture<>();
        CountDownLatch decoded = new CountDownLatch(fragmented ? 4 : 2);
        CountDownLatch wireReceived = new CountDownLatch(1);
        List<ByteBuf> held = new ArrayList<>();
        Gate gate = new Gate();
        FrameGate frameGate = new FrameGate();
        if (frameOutput) {
            gate.open = true;
        }

        ProtoConfig slots = new ProtoConfig();
        slots.setRcvSlotSize(1);

        HttpClient.Builder builder = HttpClient.newBuilder().executor(executor).connectTimeout(Duration.ofSeconds(5));
        if (secure) {
            SSLParameters params = new SSLParameters();
            params.setProtocols(new String[] { this.transport });
            builder.sslContext(tls.clientContext).sslParameters(params);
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
                if (frameOutput) {
                    ctx.addLastDecoder("observe-wire", new ProtoHandler<HttpObject, HttpObject>() {
                        private int bytes;

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                            while (src.hasMore() && dst.hasSlot()) {
                                HttpObject object = src.takeMessage();
                                this.bytes += ((HttpByteBuf) object).content().readableBytes();
                                assertTrue(dst.offerMessage(object));
                                // Four or two masked frames, with thirteen payload bytes in total.
                                if (this.bytes >= 13 + (fragmented ? 4 : 2) * 6) {
                                    wireReceived.countDown();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }
                ctx.addLast("frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                if (frameOutput) {
                    ctx.addLastDecoder("one-slot-decoded-output", slots, frameGate);
                }
                ctx.addLastDecoder("observe", new ProtoHandler<WebSocketFrame, WebSocketFrame>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<WebSocketFrame> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            WebSocketFrame frame = src.takeMessage();
                            held.add(frame.content().retain());
                            assertTrue(dst.offerMessage(frame));
                            decoded.countDown();
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("messages", new WebSocketMessageDuplex(true, 128));
                ctx.addLastDecoder("one-slot-input", slots, gate);
                accepted.complete(ctx);
            }, TcpProvider.newConfig());
            URI endpoint = URI.create((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/queue");
            WebSocket.Builder webSocket = builder.build().newWebSocketBuilder();
            long wallStarted = System.currentTimeMillis();
            long started = System.nanoTime();

            try {
                socket = webSocket.buildAsync(endpoint, new WebSocket.Listener() {
                }).get(5, TimeUnit.SECONDS);
            } catch (Exception failure) {
                failure.addSuppressed(new AssertionError("websocket connect: connectTimeoutMs=5000, waitTimeoutMs=5000" + ", monotonicMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) + ", wallMs=" + (System.currentTimeMillis() - wallStarted) + ", endpoint=" + endpoint + ", transport=" + transport + ", tcpInitializerCompleted=" + accepted.isDone() + ", fragmented=" + fragmented + ", closeBlocked=" + closeBlocked + ", frameOutput=" + frameOutput));
                throw failure;
            }

            socket.sendText(fragmented ? "\u4f60" : "\u4f60\ud83d\ude80-one", !fragmented).get(5, TimeUnit.SECONDS);
            if (fragmented) {
                socket.sendText("\ud83d\ude80", false).get(5, TimeUnit.SECONDS);
                socket.sendText("-one", true).get(5, TimeUnit.SECONDS);
            }
            assertTrue((frameOutput ? frameGate.arrived : gate.arrived).await(5, TimeUnit.SECONDS));

            socket.sendBinary(ByteBuffer.wrap(new byte[] { 0, (byte) 255 }), true).get(5, TimeUnit.SECONDS);
            if (frameOutput) {
                assertTrue(wireReceived.await(5, TimeUnit.SECONDS));
            }
            if (!frameOutput) {
                assertTrue(decoded.await(5, TimeUnit.SECONDS));
            }
            ProtoContext context = accepted.get(5, TimeUnit.SECONDS);
            // Finish the active receive pass before releasing the downstream gate.
            synchronized (context.getChannel()) {
                assertTrue(gate.received.isEmpty());
                if (!closeBlocked) {
                    if (frameOutput) {
                        frameGate.open = true;
                    } else {
                        gate.open = true;
                    }
                }
            }
            if (!closeBlocked) {
                TestReceiveEvent.publish(context);
                if (frameOutput) {
                    assertTrue(decoded.await(5, TimeUnit.SECONDS));
                }

                assertArrayEquals("\u4f60\ud83d\ude80-one".getBytes(StandardCharsets.UTF_8), gate.received.poll(5, TimeUnit.SECONDS));
                assertArrayEquals(new byte[] { 0, (byte) 255 }, gate.received.poll(5, TimeUnit.SECONDS));
            }
            context.getChannel().closeNow();
            context.getChannel().close().get(5, TimeUnit.SECONDS);
            manager.shutdown();
            for (ByteBuf payload : held)
                assertEquals(1, payload.refCnt(), "only observer reference may remain");
        } finally {
            if (socket != null) {
                socket.abort();
            }
            manager.shutdown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            // Hold source buffers so negative lost-message paths can be reclaimed after shutdown.
            for (ByteBuf payload : held) {
                while (payload.refCnt() > 1)
                    payload.release();
                payload.release();
            }
        }
    }

    private static final class FrameGate implements ProtoHandler<WebSocketFrame, WebSocketFrame> {
        private final    CountDownLatch arrived = new CountDownLatch(1);
        private volatile boolean        open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketFrame> src, ProtoSndQueue<WebSocketFrame> dst) {
            if (src.hasMore()) {
                this.arrived.countDown();
            }
            if (!this.open) {
                return ProtoStatus.Stop;
            }

            while (src.hasMore() && dst.hasSlot())
                assertTrue(dst.offerMessage(src.takeMessage()));

            return ProtoStatus.Next;
        }
    }

    private static final class Gate implements ProtoHandler<WebSocketMessage, WebSocketMessage> {
        private final    CountDownLatch              arrived  = new CountDownLatch(1);
        private final    LinkedBlockingQueue<byte[]> received = new LinkedBlockingQueue<>();
        private volatile boolean                     open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<WebSocketMessage> dst) {
            if (src.hasMore()) {
                this.arrived.countDown();
            }
            if (!this.open) {
                return ProtoStatus.Stop;
            }

            while (src.hasMore()) {
                WebSocketMessage msg = src.takeMessage();
                try {
                    assertEquals(WebSocketMessage.FINAL_SEQUENCE, msg.sequence());
                    byte[] bytes = new byte[msg.content().readableBytes()];
                    msg.content().getBytes(0, bytes, 0, bytes.length);
                    this.received.add(bytes);
                } finally {
                    msg.release();
                }
            }

            return ProtoStatus.Next;
        }
    }
}
