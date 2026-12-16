/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.AsyncContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.client.api.Result;
import org.eclipse.jetty.client.util.BufferingResponseListener;
import org.eclipse.jetty.client.util.DeferredContentProvider;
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

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ReadIdleInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final InteropTls tls;

    public Http1ReadIdleInteropTest(boolean secure) throws Exception {
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyClientReusesNetaConnectionAfterIdleNotifications() throws Exception {
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.tls != null) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        client.setIdleTimeout(10000);
        try (NetaEndpoint endpoint = new NetaEndpoint(true)) {
            NetListen listener = endpoint.manager.bind(new InetSocketAddress("127.0.0.1", 0), endpoint.initializer(), endpoint.config);
            try {
                client.start();
                for (int index = 0; index < 3; index++) {
                    ContentResponse response = client.newRequest((this.tls == null ? "http" : "https") + "://localhost:" + listener.getListenPort() + "/" + index).timeout(5, TimeUnit.SECONDS).send();
                    assertEquals(200, response.getStatus());
                    assertEquals("/" + index, response.getContentAsString());
                    endpoint.idle.clear();
                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS), "no read-idle notification");
                }
                DeferredContentProvider content = new DeferredContentProvider();
                CompletableFuture<String> streamed = new CompletableFuture<>();
                endpoint.fragments.clear();
                client.newRequest((this.tls == null ? "http" : "https") + "://localhost:" + listener.getListenPort() + "/stream").method("POST").content(content).timeout(5, TimeUnit.SECONDS).send(new BufferingResponseListener() {
                    @Override
                    public void onComplete(Result result) {
                        if (result.isFailed()) {
                            streamed.completeExceptionally(result.getFailure());
                        } else {
                            streamed.complete(result.getResponse().getStatus() + ":" + getContentAsString());
                        }
                    }
                });
                try {
                    content.offer(ByteBuffer.wrap(new byte[] { 'd', 'a' }));
                    endpoint.awaitFragmentBytes(2);
                    endpoint.idle.clear();

                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
                    assertFalse(streamed.isDone());
                    content.offer(ByteBuffer.wrap(new byte[] { 't', 'a' }));
                } finally {
                    content.close();
                }

                assertEquals("200:data", streamed.get(5, TimeUnit.SECONDS));
                assertEquals(1, endpoint.connections.get(), "a reconnect masked the read failure");
                // Finish the connection while Jetty can still process TLS close_notify.
                endpoint.ready.get(5, TimeUnit.SECONDS).close().get(5, TimeUnit.SECONDS);
            } finally {
                client.stop();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void netaClientReusesJettyConnectionAfterIdleNotifications() throws Exception {
        Server server = new Server();
        ServerConnector connector;
        if (this.tls == null) {
            connector = new ServerConnector(server);
        } else {
            SslContextFactory.Server ssl = new SslContextFactory.Server();
            ssl.setSslContext(this.tls.serverContext);
            connector = new ServerConnector(server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
        }
        connector.setHost("127.0.0.1");
        connector.setPort(0);
        server.addConnector(connector);
        Queue<Integer> remotePorts = new ConcurrentLinkedQueue<>();
        CompletableFuture<Runnable> finishBody = new CompletableFuture<>();
        server.setHandler(new AbstractHandler() {
            @Override
            public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws java.io.IOException {
                remotePorts.add(request.getRemotePort());
                if (StringUtils.equals(target, "/stream")) {
                    AsyncContext async = request.startAsync();
                    async.setTimeout(10000);
                    response.setContentLength(4);
                    response.getOutputStream().write(new byte[] { 'd', 'a' });
                    response.flushBuffer();
                    finishBody.complete(() -> {
                        try {
                            response.getOutputStream().write(new byte[] { 't', 'a' });
                        } catch (java.io.IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        } finally {
                            async.complete();
                        }
                    });
                    base.setHandled(true);
                    return;
                }

                byte[] bytes = target.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
                response.setContentLength(bytes.length);
                response.getOutputStream().write(bytes);
                base.setHandled(true);
            }
        });

        try {
            server.start();
            try (NetaEndpoint endpoint = new NetaEndpoint(false)) {
                NetChannel channel = endpoint.manager.connectAsync(new InetSocketAddress("localhost", connector.getLocalPort()), endpoint.initializer(), endpoint.config).get(5, TimeUnit.SECONDS);
                endpoint.ready.get(5, TimeUnit.SECONDS);
                for (int index = 0; index < 3; index++) {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/" + index, null);
                    request.addHeader(HttpHeaderNames.HOST, "localhost:" + connector.getLocalPort());
                    channel.sendData(request).get(5, TimeUnit.SECONDS);
                    FullHttpResponse response = endpoint.responses.poll(5, TimeUnit.SECONDS);
                    assertNotNull(response, endpoint.errors.toString());
                    try {
                        assertEquals(200, response.status().code());
                        assertEquals("/" + index, response.content().getString(0, response.content().readableBytes(), java.nio.charset.StandardCharsets.US_ASCII));
                    } finally {
                        response.release();
                    }
                    endpoint.idle.clear();
                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS), "no read-idle notification");
                }
                endpoint.fragments.clear();
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/stream", null);
                request.addHeader(HttpHeaderNames.HOST, "localhost:" + connector.getLocalPort());
                channel.sendData(request).get(5, TimeUnit.SECONDS);
                Runnable finish = finishBody.get(5, TimeUnit.SECONDS);
                try {
                    endpoint.awaitFragmentBytes(2);
                    endpoint.idle.clear();

                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
                    assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
                    assertTrue(endpoint.responses.isEmpty());
                } finally {
                    finish.run();
                }
                FullHttpResponse response = endpoint.responses.poll(5, TimeUnit.SECONDS);
                assertNotNull(response, endpoint.errors.toString());
                try {
                    assertEquals(200, response.status().code());
                    assertEquals("data", response.content().getString(0, response.content().readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    response.release();
                }

                assertEquals(4, remotePorts.size());
                assertEquals(1, remotePorts.stream().distinct().count());
                assertFalse(channel.isClose());
            }
        } finally {
            server.stop();
        }
    }

    private final class NetaEndpoint implements AutoCloseable {
        private final Queue<Throwable>                errors      = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<Long>             idle        = new LinkedBlockingQueue<>();
        private final BlockingQueue<FullHttpResponse> responses   = new LinkedBlockingQueue<>();
        private final BlockingQueue<Integer>          fragments   = new LinkedBlockingQueue<>();
        private final AtomicInteger                   connections = new AtomicInteger();
        private final CompletableFuture<SoChannel<?>> ready       = new CompletableFuture<>();
        private final NetManager                      manager;
        private final TcpSoConfig                     config      = TcpProvider.newConfig();
        private final boolean                         server;

        private NetaEndpoint(boolean server) {
            this.server = server;
            this.config.setSoReadTimeoutMs(150);
            NetConfig netConfig = new NetConfig();
            netConfig.setIoThreads(1);
            netConfig.setTaskThreads(2);
            netConfig.setThreadFactory((loader, template) -> {
                AtomicInteger sequence = new AtomicInteger();
                return task -> {
                    Thread thread = new Thread(task, String.format(template, sequence.incrementAndGet()));
                    thread.setDaemon(true);
                    thread.setContextClassLoader(loader);
                    thread.setUncaughtExceptionHandler((failedThread, failure) -> this.errors.add(failure));
                    return thread;
                };
            });
            this.manager = new NetManager(netConfig);
        }

        private ProtoInitializer initializer() {
            return ctx -> {
                if (tls != null) {
                    ctx.addLast("ssl", new SslDuplex(tls.netaConfig(this.server, "http/1.1")));
                }
                if (this.server) {
                    ctx.addLast("http", new HttpServerDuplex());
                } else {
                    ctx.addLast("http", new HttpClientDuplex());
                }
                ctx.addLastDecoder("fragments", new ProtoHandler<HttpObject, HttpObject>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            HttpObject message = src.takeMessage();
                            if (message instanceof HttpContent && ((HttpContent) message).content().readableBytes() > 0) {
                                fragments.offer(((HttpContent) message).content().readableBytes());
                            }
                            dst.offerMessage(message);
                        }
                        return ProtoStatus.Next;
                    }
                });
                if (this.server) {
                    ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                } else {
                    ctx.addLastDecoder("aggregate", new HttpResponseAggregator());
                }
                ctx.addLastDecoder("application", new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        connections.incrementAndGet();
                        if (tls == null) {
                            ready.complete(context.getChannel());
                        }
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.complete(context.getChannel());
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            HttpObject message = src.takeMessage();
                            if (message instanceof FullHttpRequest request) {
                                try {
                                    String body = StringUtils.equals(request.uri(), "/stream") ? request.content().getString(0, request.content().readableBytes(), StandardCharsets.US_ASCII) : request.uri();
                                    FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ascii(body));
                                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(response.content().readableBytes()));
                                    context.sendData(response).onFailed(f -> errors.add(f.getCause()));
                                } finally {
                                    request.release();
                                }
                            } else {
                                responses.offer((FullHttpResponse) message);
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        if (error instanceof SoReadTimeoutException) {
                            idle.offer(System.nanoTime());
                            holder.clear();
                        } else {
                            errors.add(error);
                        }
                        return ProtoStatus.Next;
                    }
                });
            };
        }

        private void awaitFragmentBytes(int expected) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            int received = 0;

            while (received < expected) {
                Integer bytes = this.fragments.poll(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                assertNotNull(bytes, "body prefix not decoded");
                received += bytes;
            }
            assertEquals(expected, received);
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            FullHttpResponse response;
            while ((response = this.responses.poll()) != null) {
                response.release();
            }
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }
}
