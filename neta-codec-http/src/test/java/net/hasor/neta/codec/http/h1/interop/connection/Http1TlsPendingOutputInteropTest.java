/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}, routed={2}, version={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TlsPendingOutputInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String protocol : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean routed : new boolean[] { false, true }) {
                    for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                        cases.add(new Object[] { protocol, oneSlot, routed, version });
                    }
                }
            }
        }

        return cases;
    }

    private final String      protocol;
    private final boolean     oneSlot;
    private final boolean     routed;
    private final HttpVersion version;
    private final InteropTls  tls = new InteropTls();

    public Http1TlsPendingOutputInteropTest(String protocol, boolean oneSlot, boolean routed, HttpVersion version) throws Exception {
        this.protocol = protocol;
        this.oneSlot = oneSlot;
        this.routed = routed;
        this.version = version;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDuringHandshakePreservesSmallRequest() throws Exception {
        int attempts = this.oneSlot && StringUtils.equals(this.protocol, "TLSv1.3") ? 8 : 1;
        for (int i = 0; i < attempts; i++) {
            checkPendingRequest(37);
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDuringHandshakePreservesMultiRecordRequest() throws Exception {
        checkPendingRequest(128 * 1024 + 19);
    }

    private void checkPendingRequest(int size) throws Exception {
        byte[] body = body(size);
        try (JettyPeer peer = new JettyPeer(); NetaClient client = new NetaClient(peer.port(), false)) {
            client.send(body);
            assertTrue(client.gate.arrived.await(5, TimeUnit.SECONDS), "peer handshake never arrived");
            assertFalse(client.channel.findProtoContext(SslContext.class).isReady());
            Future<?> closed = client.channel.close();
            assertTrue(client.closeAttempt.await(5, TimeUnit.SECONDS), "close did not flush the pipeline");
            assertFalse(closed.isDone(), "close discarded the queued request");
            assertEquals(0, client.closeEvents.get());
            assertFalse(peer.received.isDone());

            client.resumeHandshake();
            try {
                assertArrayEquals(body, peer.received.get(10, TimeUnit.SECONDS));
            } catch (TimeoutException failure) {
                ByteArrayOutputStream state = new ByteArrayOutputStream();
                client.channel.printStackTrace(new PrintStream(state));
                throw new AssertionError("pending request: ready=" + client.channel.findProtoContext(SslContext.class).isReady() + ", sent=" + client.channel.getSndBytes() + ", received=" + client.channel.getRcvBytes() + ", closed=" + closed.isDone() + ", errors=" + client.errors + "\n" + state, failure);
            }
            closed.get(5, TimeUnit.SECONDS);

            assertEquals(1, client.closeEvents.get());
            assertEquals(0, client.requestBody.refCnt());
            assertTrue(client.errors.isEmpty(), client.errors.toString());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedIdentityClosesWithoutSendingQueuedRequest() throws Exception {
        try (JettyPeer peer = new JettyPeer(); NetaClient client = new NetaClient(peer.port(), true)) {
            client.send(body(128 * 1024 + 19));
            assertTrue(client.gate.arrived.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> closed = new CompletableFuture<>();
            client.channel.onClose(ch -> closed.complete(null));
            client.resumeHandshake();
            closed.get(5, TimeUnit.SECONDS);

            assertFalse(peer.received.isDone(), "unverified peer received HTTP data");
            assertEquals(0, client.requestBody.refCnt());
        }
    }

    private static byte[] body(int size) {
        byte[] result = new byte[size];
        for (int i = 0; i < size; i++) {
            result[i] = (byte) (i * 31 + 17);
        }

        return result;
    }

    private final class NetaClient implements AutoCloseable {
        private final NetManager       manager      = new NetManager();
        private final HandshakeGate    gate         = new HandshakeGate();
        private final CountDownLatch   closeAttempt = new CountDownLatch(1);
        private final AtomicInteger    closeEvents  = new AtomicInteger();
        private final Queue<Throwable> errors       = new ConcurrentLinkedQueue<>();
        private final NetChannel       channel;
        private       ByteBuf          requestBody;

        private NetaClient(int port, boolean wrongIdentity) throws Exception {
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            SslConfig ssl = tls.netaConfig(false, "http/1.1");
            ssl.setProtocols(new String[] { protocol });
            ssl.setPeerHost(wrongIdentity ? "wrong.example" : "localhost");
            ssl.setEndpointAlgorithm("HTTPS");
            ProtoConfig gateLimits = new ProtoConfig();
            gateLimits.setSndSlotSize(limits.getSndSlotSize());
            ProtoInitializer http = ctx -> ctx.addLast("http", limits, new HttpClientDuplex());
            try {
                this.channel = this.manager.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    ctx.addLastDecoder("handshake-gate", gateLimits, this.gate);
                    ctx.addLast("tls", limits, new SslDuplex(ssl));
                    ctx.addLastEncoder("observe-close", new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                            while (src.hasMore() && dst.hasSlot()) {
                                assertTrue(dst.offerMessage(src.takeMessage()));
                            }
                            if (context.getChannel().isClose()) {
                                closeAttempt.countDown();
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            if (event.getData() == SoCloseEvent.INSTANCE) {
                                closeEvents.incrementAndGet();
                            }
                            return true;
                        }
                    });
                    if (routed) {
                        ProtoRoutingDuplex<ByteBuf, HttpObject> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, HttpObject>) (context, src, dst) -> "http");
                        route.addBranch("http", http);
                        ctx.addLast("route", limits, route);
                    } else {
                        http.config(ctx);
                    }
                }, TcpProvider.newConfig());
                this.channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> this.errors.add(p.getError()));
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        private void send(byte[] body) throws Exception {
            this.requestBody = ByteBuf.wrap(body);
            FullHttpRequest request = new DefaultFullHttpRequest(version, HttpMethod.POST, "/pending?value=1", this.requestBody);
            request.scheme("https");
            request.addHeader(HttpHeaderNames.HOST, "localhost");
            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
            request.addHeader(HttpHeaderNames.CONNECTION, "close");
            this.channel.sendData(request).get(5, TimeUnit.SECONDS);
        }

        private void resumeHandshake() {
            this.gate.open = true;
            ((SoContextService) this.channel.getContext()).notifyRcvChannelData(this.channel.getChannelId());
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            if (this.requestBody != null) {
                assertEquals(0, this.requestBody.refCnt());
            }
        }
    }

    private static final class HandshakeGate implements ProtoHandler<ByteBuf, ByteBuf> {
        private final    CountDownLatch arrived = new CountDownLatch(1);
        private volatile boolean        open;
        private          int            heldBytes;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (src.hasMore()) {
                this.arrived.countDown();
            }
            if (this.open) {
                while (src.hasMore() && dst.hasSlot()) {
                    assertTrue(dst.offerMessage(src.takeMessage()));
                }
            } else {
                // Bound the held flight in bytes, independent of TCP read fragmentation.
                this.heldBytes = 0;
                src.peekEachMessage(data -> this.heldBytes += data.readableBytes());
                assertTrue(this.heldBytes <= 32768, "unexpectedly large peer handshake");
            }
            return ProtoStatus.Next;
        }
    }

    private final class JettyPeer implements AutoCloseable {
        private final Server                    server   = new Server();
        private final ServerConnector           connector;
        private final CompletableFuture<byte[]> received = new CompletableFuture<>();

        private JettyPeer() throws Exception {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(tls.serverContext);
            ssl.setIncludeProtocols(protocol);
            this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest input, HttpServletResponse response) {
                    base.setHandled(true);
                    try {
                        assertEquals("POST", input.getMethod());
                        assertEquals("/pending", input.getRequestURI());
                        assertEquals("value=1", input.getQueryString());
                        assertEquals(version.text(), input.getProtocol());
                        byte[] body = input.getInputStream().readAllBytes();
                        assertEquals(body.length, input.getContentLengthLong());
                        response.setStatus(204);
                        received.complete(body);
                    } catch (Throwable failure) {
                        received.completeExceptionally(failure);
                    }
                }
            });

            try {
                this.server.start();
            } catch (Exception | Error failure) {
                this.server.stop();
                throw failure;
            }
        }

        private int port() {
            return this.connector.getLocalPort();
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            this.server.join();
        }
    }
}
