/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpServerDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import okhttp3.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "transport={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("transports")
public class WebSocketOutboundBackpressureInteropTest {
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

    public WebSocketOutboundBackpressureInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = new InteropTls();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpReceivesBothMessagesThroughOneOutputSlot() throws Exception {
        verify(0, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpReassemblesAllFragmentsThroughOneOutputSlot() throws Exception {
        verify(2, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedOutputReleasesMessagesAndFragments() throws Exception {
        verify(2, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpReceivesBothFramesThroughOneEncodedOutputSlot() throws Exception {
        verify(0, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedEncodedOutputReleasesFrames() throws Exception {
        verify(0, true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpInflatesBothMessagesThroughOneExtensionOutputSlot() throws Exception {
        verify(0, false, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedExtensionOutputReleasesFrames() throws Exception {
        verify(0, true, false, true);
    }

    private void verify(int fragmentSize, boolean closeBlocked) throws Exception {
        verify(fragmentSize, closeBlocked, false);
    }

    private void verify(int fragmentSize, boolean closeBlocked, boolean frameOutput) throws Exception {
        verify(fragmentSize, closeBlocked, frameOutput, false);
    }

    private void verify(int fragmentSize, boolean closeBlocked, boolean frameOutput, boolean extensionOutput) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetManager manager = new NetManager();
        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        CompletableFuture<Void> opened = new CompletableFuture<>();
        AtomicReference<String> negotiatedExtension = new AtomicReference<>();
        LinkedBlockingQueue<String> received = new LinkedBlockingQueue<>();
        Gate gate = new Gate();

        ProtoConfig slots = new ProtoConfig();
        slots.setSndSlotSize(1);

        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS);
        if (secure) {
            builder.sslSocketFactory(tls.clientContext.getSocketFactory(), tls.trustManager);
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(TlsVersion.forJavaName(this.transport)).build()));
        }
        OkHttpClient client = builder.build();
        WebSocket socket = null;
        ByteBuf first = ByteBuf.wrap("\u4f60\ud83d\ude80-one".getBytes(StandardCharsets.UTF_8));
        ByteBuf second = ByteBuf.wrap("second".getBytes(StandardCharsets.UTF_8));

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (secure) {
                    SslConfig config = tls.netaConfig(true);
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", new SslDuplex(config));
                }

                ctx.addLast("http", new HttpServerDuplex());
                WebSocketSettings settings = WebSocketSettings.of(WebSocketVersion.V13);
                if (extensionOutput) {
                    settings.usePerMessageDeflateDefaults().handshakeAuthorizer((scope, request, callback) -> {
                        DefaultHttpHeaders headers = new DefaultHttpHeaders();
                        headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, "permessage-deflate");
                        callback.accept(headers);
                    });
                }
                ctx.addLast("handshake", new WebSocketServerHandshakeDuplex(settings));
                if (frameOutput) {
                    ctx.addLastEncoder("one-slot-encoded-output", slots, gate);
                }
                ctx.addLast("frames", new WebSocketFrameDuplex(WebSocketVersion.V13));
                if (extensionOutput) {
                    ctx.addLastEncoder("one-slot-extension-output", slots, gate);
                    ctx.addLast("extensions", new WebSocketExtensionDuplex());
                } else if (!frameOutput) {
                    ctx.addLastEncoder("one-slot-output", slots, gate);
                    ctx.addLastEncoder("messages", new WebSocketOutboundHandler(fragmentSize));
                }
                accepted.complete((NetChannel) ctx.getChannel());
            }, TcpProvider.newConfig());
            socket = client.newWebSocket(new Request.Builder().url((secure ? "wss" : "ws") + "://localhost:" + listener.getListenPort() + "/queue").build(), new WebSocketListener() {
                @Override
                public void onOpen(WebSocket websocket, Response response) {
                    negotiatedExtension.set(response.header(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS));
                    opened.complete(null);
                }

                @Override
                public void onMessage(WebSocket websocket, String message) {
                    received.add(message);
                }

                @Override
                public void onFailure(WebSocket websocket, Throwable failure, Response response) {
                    opened.completeExceptionally(failure);
                }
            });
            opened.get(5, TimeUnit.SECONDS);
            if (extensionOutput) {
                assertEquals("permessage-deflate", negotiatedExtension.get());
            }
            NetChannel channel = accepted.get(5, TimeUnit.SECONDS);
            first.retain();
            second.retain();
            Future<?> sent = channel.sendData(frameOutput || extensionOutput ? new Object[] { WebSocketUtils.textFrame(true, false, null, first), WebSocketUtils.textFrame(true, false, null, second) } : new Object[] { WebSocketUtils.textMessage(first), WebSocketUtils.textMessage(second) });
            assertTrue(gate.arrived.await(5, TimeUnit.SECONDS));
            // The attempt Future covers produced wire bytes, not objects still held by encoders.
            if (frameOutput || extensionOutput) {
                assertEquals(1, first.refCnt(), "the first frame has been encoded");
            } else {
                assertTrue(first.refCnt() > 1, "the unfinished first message remains owned");
            }

            assertTrue(second.refCnt() > 1, "the second message remains queued");
            assertTrue(received.isEmpty());
            if (closeBlocked) {
                channel.closeNow();
                channel.close().get(5, TimeUnit.SECONDS);
                assertTrue(sent.isDone(), "the transport attempt must terminate on close");
            } else {
                gate.open = true;
                channel.flush().get(5, TimeUnit.SECONDS);
                sent.get(5, TimeUnit.SECONDS);

                assertEquals("\u4f60\ud83d\ude80-one", received.poll(5, TimeUnit.SECONDS));
                assertEquals("second", received.poll(5, TimeUnit.SECONDS));
            }

            assertEquals(1, first.refCnt());
            assertEquals(1, second.refCnt());
        } finally {
            if (socket != null) {
                socket.cancel();
            }
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            manager.shutdown();
            // Negative dropped-output runs can leave additional unreachable references to these held buffers.
            while (first.refCnt() > 1)
                first.release();
            while (second.refCnt() > 1)
                second.release();
            first.release();
            second.release();
        }
    }

    private static final class Gate implements ProtoHandler<Object, Object> {
        private final    CountDownLatch arrived = new CountDownLatch(1);
        private volatile boolean        open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
            if (src.hasMore()) {
                this.arrived.countDown();
            }
            if (!this.open) {
                return ProtoStatus.Stop;
            }

            while (src.hasMore() && dst.hasSlot())
                dst.offerMessage(src.takeMessage());

            return ProtoStatus.Next;
        }
    }
}
