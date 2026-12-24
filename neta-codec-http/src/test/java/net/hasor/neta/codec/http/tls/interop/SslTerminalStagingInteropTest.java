/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.server.*;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0},direct={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class SslTerminalStagingInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" })
            for (boolean direct : new boolean[] { false, true })
                values.add(new Object[] { protocol, direct });

        return values;
    }

    private final String     protocol;
    private final boolean    direct;
    private final InteropTls tls = new InteropTls();

    public SslTerminalStagingInteropTest(String protocol, boolean direct) throws Exception {
        this.protocol = protocol;
        this.direct = direct;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseReleasesStagingButPreservesDeliveredResponse() throws Exception {
        checkClose(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulCloseReleasesStagingButPreservesDeliveredResponse() throws Exception {
        checkClose(true);
    }

    private void checkClose(boolean graceful) throws Exception {
        try (Peer peer = new Peer(false, null)) {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/retained");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            peer.channel.sendData(request).get(5, TimeUnit.SECONDS);
            FullHttpResponse response = peer.response.get(5, TimeUnit.SECONDS);
            try {
                assertEquals(200, response.status().code());
                assertTrue(peer.context.isReady());
                peer.allocator.assertAllocated();
                if (graceful) {
                    peer.channel.close().get(5, TimeUnit.SECONDS);
                } else {
                    peer.channel.closeNow();
                }
                peer.closed.get(5, TimeUnit.SECONDS);
                synchronized (peer.channel) {
                    peer.allocator.assertDetached(peer.context);
                    assertFalse(peer.context.isReady());
                    assertEquals(protocol, peer.context.getProtocol());
                    assertEquals(1, response.content().refCnt());
                    byte[] bytes = new byte[response.content().readableBytes()];
                    response.content().readBytes(bytes);

                    assertEquals("retained-application-body", new String(bytes, StandardCharsets.UTF_8));
                    assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                }
            } finally {
                response.release();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedIdentityDetachesStagingWithoutHttpDispatch() throws Exception {
        try (Peer peer = new Peer(true, null)) {
            peer.closed.get(5, TimeUnit.SECONDS);
            synchronized (peer.channel) {
                assertFalse(peer.errors.isEmpty());
                assertFalse(peer.ready.isDone());
                peer.allocator.assertDetached(peer.context);
                assertFalse(peer.context.isReady());
                assertFalse(peer.response.isDone());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDuringHandshakeStartDetachesStaging() throws Exception {
        checkCallbackClose(SslHandshakePhaseEnum.START);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDuringHandshakeCompletionDetachesStaging() throws Exception {
        checkCallbackClose(SslHandshakePhaseEnum.COMPLETE);
    }

    private void checkCallbackClose(SslHandshakePhaseEnum phase) throws Exception {
        try (Peer peer = new Peer(false, phase)) {
            peer.callback.get(5, TimeUnit.SECONDS);
            peer.closed.get(5, TimeUnit.SECONDS);
            synchronized (peer.channel) {
                peer.allocator.assertDetached(peer.context);
                assertFalse(peer.context.isReady());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverForceCloseDetachesRetainedSessionAfterJettyExchange() throws Exception {
        checkServerClose(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverGracefulCloseDetachesRetainedSessionAfterJettyExchange() throws Exception {
        checkServerClose(true);
    }

    private void checkServerClose(boolean graceful) throws Exception {
        StagingAllocator allocator = new StagingAllocator(direct);
        NetConfig config = new NetConfig();
        config.setBufAllocator(allocator);
        NetManager manager = new NetManager(config);

        SslContextFactory.Client factory = new SslContextFactory.Client();
        factory.setSslContext(tls.clientContext);
        factory.setIncludeProtocols(protocol);
        factory.setEndpointIdentificationAlgorithm("HTTPS");
        HttpClient peer = new HttpClient(factory);

        CompletableFuture<SslContext> accepted = new CompletableFuture<>();
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();

        try {
            SslConfig ssl = tls.netaConfig(true);
            ssl.setProtocols(new String[] { protocol });
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                stack.addLast("tls", new ObservedTlsDuplex(ssl, allocator) {
                    @Override
                    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
                        super.onInit(name, rcvSize, sndSize, context);
                        accepted.complete(context.context(SslContext.class));
                        context.getChannel().onClose(channel -> closed.complete(null));
                    }
                });
                stack.addLast("http", new HttpServerDuplex());
                stack.addLast("aggregate", new HttpServerDuplexAggregator(1024));
                stack.getChannel().subscribe(payload -> payload.getError() != null, payload -> errors.add(payload.getError()));
                stack.addLastDecoder("reply", new ProtoHandler<FullHttpRequest, FullHttpRequest>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<FullHttpRequest> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest request = src.takeMessage();
                            try {
                                DefaultFullHttpResponse reply = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.wrap("server-response".getBytes(StandardCharsets.US_ASCII)));
                                reply.setHeader(HttpHeaderNames.CONTENT_LENGTH, "15");
                                context.sendData(reply);
                            } finally {
                                request.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            peer.start();
            ContentResponse response = peer.newRequest("https://localhost:" + listener.getListenPort() + "/retained").timeout(5, TimeUnit.SECONDS).send();
            assertEquals(200, response.getStatus());
            assertEquals("server-response", response.getContentAsString());
            SslContext context = accepted.get(5, TimeUnit.SECONDS);
            assertTrue(context.isReady());
            assertEquals(protocol, context.getProtocol());
            allocator.assertAllocated();
            if (graceful) {
                context.getChannel().close().get(5, TimeUnit.SECONDS);
            } else {
                context.getChannel().closeNow();
            }
            closed.get(5, TimeUnit.SECONDS);
            synchronized (context.getChannel()) {
                allocator.assertDetached(context);
                assertFalse(context.isReady());
                assertTrue(errors.isEmpty(), errors.toString());
            }
        } finally {
            try {
                peer.stop();
            } finally {
                manager.shutdown();
            }
        }
    }

    private static final class StagingAllocator extends BasicByteBufAllocator {
        private final boolean                         direct;
        private final ThreadLocal<Boolean>            inTls   = new ThreadLocal<>();
        private final List<WeakReference<ByteBuffer>> staging = new CopyOnWriteArrayList<>();

        private StagingAllocator(boolean direct) {
            super(false, 4096, 4096);
            this.direct = direct;
        }

        @Override
        public boolean isDirect() {
            return this.direct;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            ByteBuffer buffer = this.direct ? ByteBuffer.allocateDirect(capacity) : ByteBuffer.allocate(capacity);
            if (Boolean.TRUE.equals(this.inTls.get())) {
                assertEquals(this.direct, buffer.isDirect());
                assertTrue(buffer.capacity() > 0);
                this.staging.add(new WeakReference<>(buffer));
            }
            return buffer;
        }

        private void assertAllocated() {
            assertEquals(4, this.staging.stream().filter(reference -> !reference.refersTo(null)).count());
        }

        private void assertDetached(SslContext context) throws InterruptedException {
            assertTrue(this.staging.size() >= 4, "TLS did not allocate its four staging buffers");
            try {
                for (int attempt = 0; attempt < 20 && this.hasStaging(); attempt++) {
                    System.gc();
                    if (this.hasStaging()) {
                        Thread.sleep(100);
                    }
                }
                assertFalse(this.hasStaging(), "retained SSL context still owns TLS staging");
            } finally {
                Reference.reachabilityFence(context);
            }
        }

        private boolean hasStaging() {
            return this.staging.stream().anyMatch(reference -> !reference.refersTo(null));
        }
    }

    private static class ObservedTlsDuplex extends SslDuplex {
        private final StagingAllocator allocator;

        private ObservedTlsDuplex(SslConfig config, StagingAllocator allocator) {
            super(config);
            this.allocator = allocator;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
            Boolean previous = this.allocator.inTls.get();
            this.allocator.inTls.set(true);
            try {
                return super.onMessage(context, receive, rcvUp, rcvDown, sndUp, sndDown);
            } finally {
                if (previous == null) {
                    this.allocator.inTls.remove();
                } else {
                    this.allocator.inTls.set(previous);
                }
            }
        }
    }

    private final class Peer implements AutoCloseable {
        private final    Server                              server    = new Server();
        private final    NetManager                          manager;
        private final    StagingAllocator                    allocator = new StagingAllocator(direct);
        private final    CompletableFuture<Void>             ready     = new CompletableFuture<>();
        private final    CompletableFuture<Void>             callback  = new CompletableFuture<>();
        private final    CompletableFuture<Void>             closed    = new CompletableFuture<>();
        private final    CompletableFuture<FullHttpResponse> response  = new CompletableFuture<>();
        private final    Queue<Throwable>                    errors    = new ConcurrentLinkedQueue<>();
        private volatile SslContext                          context;
        private          NetChannel                          channel;

        private Peer(boolean wrongIdentity, SslHandshakePhaseEnum closePhase) throws Exception {
            NetConfig config = new NetConfig();
            config.setBufAllocator(this.allocator);
            this.manager = new NetManager(config);
            try {
                SslContextFactory.Server factory = new SslContextFactory.Server();
                factory.setSslContext(tls.serverContext);
                factory.setIncludeProtocols(protocol);
                ServerConnector connector = new ServerConnector(this.server, new SslConnectionFactory(factory, "http/1.1"), new HttpConnectionFactory());
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                this.server.addConnector(connector);
                this.server.setHandler(new AbstractHandler() {
                    @Override
                    public void handle(String target, Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                        response.setStatus(200);
                        response.getWriter().write("retained-application-body");
                        base.setHandled(true);
                    }
                });

                this.server.start();
                SslConfig ssl = tls.netaConfig(false);
                ssl.setProtocols(new String[] { protocol });
                ssl.setPeerHost(wrongIdentity ? "wrong.example" : "localhost");
                ssl.setEndpointAlgorithm("HTTPS");
                ProtoInitializer initializer = stack -> {
                    this.channel = (NetChannel) stack.getChannel();
                    stack.getChannel().onClose(channel -> closed.complete(null));
                    stack.getChannel().subscribe(payload -> {
                        if (payload.getError() != null) {
                            errors.add(payload.getError());
                        }
                        if (payload.isInbound() && payload.getData() instanceof FullHttpResponse message) {
                            if (!response.complete(message)) {
                                message.release();
                            }
                        }
                    });
                    stack.addLast("tls", new ObservedTlsDuplex(ssl, allocator) {
                        @Override
                        public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                            super.onInit(name, rcvSize, sndSize, ctx);
                            context = ctx.context(SslContext.class);
                        }

                        @Override
                        public boolean onEvent(ProtoContext ctx, SoEvent event, boolean isRcv) throws Throwable {
                            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                                ready.complete(null);
                            }
                            if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).getPhase() == closePhase) {
                                try {
                                    allocator.assertAllocated();
                                    ctx.getChannel().closeNow();

                                    System.gc();
                                    allocator.assertAllocated();
                                    assertFalse(context.isReady());
                                    callback.complete(null);
                                } catch (Throwable failure) {
                                    callback.completeExceptionally(failure);
                                    throw failure;
                                }
                            }
                            return super.onEvent(ctx, event, isRcv);
                        }
                    });
                    stack.addLast("http", new HttpClientDuplex());
                    stack.addLast("aggregate", new HttpClientDuplexAggregator(1024));
                };
                try {
                    this.manager.connectSync(new InetSocketAddress("127.0.0.1", connector.getLocalPort()), initializer, TcpProvider.newConfig());
                } catch (SoConnectException | ClosedChannelException failure) {
                    // closeNow() can win either initialization or connection completion.
                    // The START callback must still finish all staging assertions.
                    if (closePhase != SslHandshakePhaseEnum.START) {
                        throw failure;
                    }
                    this.callback.get(5, TimeUnit.SECONDS);
                }
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
            } finally {
                this.server.stop();
                this.server.join();
            }
        }
    }
}
