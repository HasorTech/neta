/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.util.FutureResponseListener;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}, oneSlot={1}, routed={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1GracefulOutputInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean secure : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean routed : new boolean[] { false, true }) {
                    cases.add(new Object[] { secure, oneSlot, routed });
                }
            }
        }

        return cases;
    }

    private final InteropTls tls;
    private final boolean    oneSlot;
    private final boolean    routed;

    public Http1GracefulOutputInteropTest(boolean secure, boolean oneSlot, boolean routed) throws Exception {
        this.tls = secure ? new InteropTls() : null;
        this.oneSlot = oneSlot;
        this.routed = routed;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http10ResponseCompletesBeforeClose() throws Exception {
        checkResponse(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11FixedResponseCompletesBeforeClose() throws Exception {
        checkResponse(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http11ChunkedResponseCompletesBeforeClose() throws Exception {
        checkResponse(true, true);
    }

    private void checkResponse(boolean http11, boolean chunked) throws Exception {
        byte[] body = new byte[128 * 1024 + 19];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 31 + 17);
        }
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.tls != null) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        try (NetaServer server = new NetaServer(body, http11, chunked)) {
            try {
                client.start();
                Request request = client.newRequest((this.tls == null ? "http" : "https") + "://localhost:" + server.port + "/drain").version(http11 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_1 : org.eclipse.jetty.http.HttpVersion.HTTP_1_0).header("Connection", "close").timeout(10, TimeUnit.SECONDS);
                FutureResponseListener result = new FutureResponseListener(request, body.length + 1024);
                request.send(result);

                assertTrue(server.closeRequested.await(5, TimeUnit.SECONDS), "server did not request close");
                assertTrue(server.gate.closeAttempt.await(5, TimeUnit.SECONDS), "close did not revisit the blocked encoder");
                assertFalse(server.closed.isDone(), "close discarded the blocked response");
                assertFalse(result.isDone(), "response escaped the blocked encoder");
                assertEquals(0, server.gate.closeEvents.get(), "close event overtook the response");
                server.gate.open = true;

                ContentResponse response = result.get(10, TimeUnit.SECONDS);
                assertEquals(200, response.getStatus());
                assertEquals(http11 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_1 : org.eclipse.jetty.http.HttpVersion.HTTP_1_0, response.getVersion());
                assertEquals(chunked ? "chunked" : null, response.getHeaders().get("Transfer-Encoding"));
                assertArrayEquals(body, response.getContent());
                server.closed.get(5, TimeUnit.SECONDS);

                assertEquals(1, server.gate.closeEvents.get());
                assertTrue(server.errors.isEmpty(), server.errors.toString());
                assertEquals(0, server.responseBody.refCnt());
            } finally {
                server.gate.open = true;
                client.stop();
            }
        }
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       manager        = new NetManager();
        private final Gate             gate           = new Gate();
        private final Queue<Throwable> errors         = new ConcurrentLinkedQueue<>();
        private final CountDownLatch   closeRequested = new CountDownLatch(1);
        private final int              port;
        private       Future<?>        closed;
        private       ByteBuf          responseBody;

        private NetaServer(byte[] body, boolean http11, boolean chunked) throws Exception {
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ProtoInitializer http = ctx -> {
                ctx.addLastEncoder("gate", limits, this.gate);
                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                ctx.addLastDecoder("respond", new ProtoHandler<FullHttpRequest, Object>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        context.getChannel().subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest request = src.takeMessage();
                            try {
                                assertFalse(request.isBad());
                                responseBody = ByteBuf.wrap(body);
                                FullHttpResponse response = new DefaultFullHttpResponse(http11 ? HttpVersion.HTTP_1_1 : HttpVersion.HTTP_1_0, HttpStatus.OK, responseBody);
                                response.addHeader(HttpHeaderNames.CONNECTION, "close");
                                response.addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : Integer.toString(body.length));
                                context.sendData(response).onFailed(f -> errors.add(f.getCause()));
                                closed = context.getChannel().close();
                                closeRequested.countDown();
                            } finally {
                                request.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            };
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        ctx.addLast("tls", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                    }
                    if (routed) {
                        ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "http");
                        route.addBranch("http", http);
                        ctx.addLast("route", limits, route);
                    } else {
                        http.config(ctx);
                    }
                }, TcpProvider.newConfig()).getListenPort();
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }

    private static final class Gate implements ProtoHandler<ByteBuf, ByteBuf> {
        private final    CountDownLatch closeAttempt = new CountDownLatch(1);
        private final    AtomicInteger  closeEvents  = new AtomicInteger();
        private volatile boolean        open;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (!this.open) {
                if (context.getChannel().isClose() && src.hasMore()) {
                    this.closeAttempt.countDown();
                }
                return ProtoStatus.Next;
            }

            while (src.hasMore() && dst.hasSlot()) {
                assertTrue(dst.offerMessage(src.takeMessage()));
            }

            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() == SoCloseEvent.INSTANCE) {
                this.closeEvents.incrementAndGet();
            }
            return true;
        }
    }
}
