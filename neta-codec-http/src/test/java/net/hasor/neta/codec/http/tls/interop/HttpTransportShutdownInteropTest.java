/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.AsyncContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import org.eclipse.jetty.io.Connection;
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
public class HttpTransportShutdownInteropTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final InteropTls tls;

    public HttpTransportShutdownInteropTest(boolean secure) throws Exception {
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void cancelledPendingConnectClosesJettySocketBeforeNetaCallback() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        try (JettyPeer peer = new JettyPeer(); NetaClient client = new NetaClient()) {
            ((SoContextService) client.manager.getContext()).getIoExecutor().execute(() -> {
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        client.failures.add(new AssertionError("connect callback gate not released"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                Future<NetChannel> connected = client.connect(peer.port());
                assertTrue(peer.opened.await(3, TimeUnit.SECONDS), "Jetty did not accept the TCP connection");
                assertFalse(connected.isDone());
                assertEquals(1, peer.closed.getCount());
                assertTrue(connected.cancel());
                assertTrue(peer.closed.await(3, TimeUnit.SECONDS), "Jetty socket remains open while Neta callback is blocked");
                assertEquals(0, client.initialized.get());
                assertEquals(0, peer.requests.get());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    public void shutdownDuringPartialJettyResponseClosesSocketAndOwnedThreads() throws Exception {
        try (JettyPeer peer = new JettyPeer(); NetaClient client = new NetaClient()) {
            NetChannel channel = client.connect(peer.port()).get(5, TimeUnit.SECONDS);
            client.ready.get(5, TimeUnit.SECONDS);
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/stream", null);
            request.addHeader(HttpHeaderNames.HOST, "localhost:" + peer.port());
            channel.sendData(request).get(5, TimeUnit.SECONDS);

            assertTrue(client.partialBody.await(5, TimeUnit.SECONDS), "response body prefix not delivered");
            assertEquals(1, peer.requests.get());
            assertEquals(1, client.bodyBytes.get());
            assertEquals(0, client.completeBodies.get());
            assertFalse(channel.isClose());
            client.manager.shutdown();
            peer.finishResponse();

            assertTrue(peer.closed.await(5, TimeUnit.SECONDS), "Jetty did not observe client shutdown");
            assertTrue(channel.isClose());
            assertEquals(1, client.bodyBytes.get());
            assertEquals(0, client.completeBodies.get());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingQueuedSendObserversDoNotInterruptHttpShutdown() throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        AtomicBoolean throwing = new AtomicBoolean(true);
        AtomicInteger notified = new AtomicInteger();

        try (JettyPeer peer = new JettyPeer(); NetaClient client = new NetaClient()) {
            NetChannel channel = client.connect(peer.port()).get(5, TimeUnit.SECONDS);
            ProtoContext pipeline = client.ready.get(5, TimeUnit.SECONDS);
            FullHttpRequest first = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/stream", null);
            first.addHeader(HttpHeaderNames.HOST, "localhost:" + peer.port());
            channel.sendData(first).get(5, TimeUnit.SECONDS);
            assertTrue(client.partialBody.await(5, TimeUnit.SECONDS));
            // Encode on a worker while holding the channel lock to defer transport writes until closeNow.
            FutureTask<Void> shutdown = new FutureTask<>(() -> {
                List<Future<?>> sends = new ArrayList<>();
                try {
                    for (int i = 0; i < 16; i++) {
                        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/unsent-" + i, null);
                        request.addHeader(HttpHeaderNames.HOST, "localhost:" + peer.port());
                        Future<?> sent = channel.sendData(request);
                        assertFalse(sent.isDone(), "fixture did not hold transport admission");
                        sent.onFailed(done -> {
                            notified.incrementAndGet();
                            if (throwing.get()) {
                                throw new AssertionError("send observer error");
                            }
                        });
                        sends.add(sent);
                    }
                    assertTrue(channel.getPendingSendBytes() > 0);
                    channel.closeNow();

                    assertEquals(0, channel.getPendingSendBytes());
                    assertEquals(sends.size(), notified.get());
                    for (Future<?> sent : sends) {
                        assertTrue(sent.isDone());
                        assertNotNull(sent.getCause());
                    }
                } finally {
                    throwing.set(false);
                    channel.closeNow();
                }
                return null;
            });
            pipeline.schedule(shutdown, 0, TimeUnit.MILLISECONDS);
            shutdown.get(5, TimeUnit.SECONDS);
            channel.close().get(5, TimeUnit.SECONDS);
            peer.finishResponse();

            assertTrue(peer.closed.await(5, TimeUnit.SECONDS));
            assertEquals(1, peer.requests.get(), "purged requests reached the peer");
            assertEquals(0, client.completeBodies.get());
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }

    private final class JettyPeer implements AutoCloseable {
        private final    Server          server   = new Server();
        private final    ServerConnector connector;
        private final    CountDownLatch  opened   = new CountDownLatch(1);
        private final    CountDownLatch  closed   = new CountDownLatch(1);
        private final    AtomicInteger   requests = new AtomicInteger();
        private volatile AsyncContext    response;

        private JettyPeer() throws Exception {
            if (tls == null) {
                this.connector = new ServerConnector(this.server);
            } else {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.connector.addBean(new Connection.Listener() {
                @Override
                public void onOpened(Connection connection) {
                    opened.countDown();
                }

                @Override
                public void onClosed(Connection connection) {
                    closed.countDown();
                }
            });
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse output) throws java.io.IOException {
                    requests.incrementAndGet();
                    response = request.startAsync();
                    response.setTimeout(10000);
                    output.setContentLength(4);
                    output.getOutputStream().write('a');
                    output.flushBuffer();
                    base.setHandled(true);
                }
            });

            this.server.start();
        }

        private int port() {
            return this.connector.getLocalPort();
        }

        private void finishResponse() {
            try {
                this.response.getResponse().getOutputStream().write(new byte[] { 'b', 'c', 'd' });
                this.response.getResponse().flushBuffer();
            } catch (java.io.IOException expectedOnDisconnect) {
                // The client has closed; either this write or Jetty's next read observes it.
            } finally {
                this.response.complete();
            }
        }

        @Override
        public void close() throws Exception {
            if (this.response != null) {
                try {
                    this.response.complete();
                } catch (IllegalStateException ignored) {
                    // Jetty may already have completed the exchange on disconnect.
                }
            }
            this.server.stop();
        }
    }

    private final class NetaClient implements AutoCloseable {
        private final Queue<Throwable>                failures       = new ConcurrentLinkedQueue<>();
        private final ThreadGroup                     threads        = new ThreadGroup("http-shutdown-interop") {
            @Override
            public void uncaughtException(Thread thread, Throwable error) {
                failures.add(new AssertionError(thread.getName(), error));
            }
        };
        private final NetManager                      manager;
        private final CompletableFuture<ProtoContext> ready          = new CompletableFuture<>();
        private final CountDownLatch                  partialBody    = new CountDownLatch(1);
        private final AtomicInteger                   initialized    = new AtomicInteger();
        private final AtomicInteger                   bodyBytes      = new AtomicInteger();
        private final AtomicInteger                   completeBodies = new AtomicInteger();

        private NetaClient() {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(2);
            config.setThreadFactory((loader, template) -> {
                AtomicInteger sequence = new AtomicInteger();
                return task -> {
                    Thread thread = new Thread(this.threads, task, String.format(template, sequence.incrementAndGet()));
                    thread.setDaemon(true);
                    thread.setContextClassLoader(loader);
                    return thread;
                };
            });
            this.manager = new NetManager(config);
        }

        private Future<NetChannel> connect(int port) throws Exception {
            return runOwned(() -> this.manager.connectAsync(new InetSocketAddress("localhost", port), ctx -> {
                this.initialized.incrementAndGet();
                if (tls != null) {
                    SslConfig ssl = tls.netaConfig(false, "http/1.1");
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                    ctx.addLast("tls", new SslDuplex(ssl));
                }

                ctx.addLast("http", new HttpClientDuplex());
                ctx.addLastDecoder("application", new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        if (tls == null) {
                            ready.complete(context);
                        }
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.complete(context);
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            HttpObject message = src.takeMessage();
                            try {
                                if (message instanceof LastHttpContent) {
                                    completeBodies.incrementAndGet();
                                }
                                if (message instanceof HttpContent) {
                                    bodyBytes.addAndGet(((HttpContent) message).content().readableBytes());
                                    partialBody.countDown();
                                }
                            } finally {
                                message.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        failures.add(error);
                        ready.completeExceptionally(error);
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig()));
        }

        private <T> T runOwned(Callable<T> action) throws Exception {
            FutureTask<T> task = new FutureTask<>(action);
            Thread thread = new Thread(this.threads, task, "http-shutdown-driver");
            thread.setDaemon(true);
            thread.start();
            return task.get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            Thread[] owned = new Thread[Math.max(16, this.threads.activeCount() * 2)];
            int count = this.threads.enumerate(owned);

            for (int i = 0; i < count; i++) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (owned[i].isAlive() && System.nanoTime() - deadline < 0) {
                    owned[i].join(25);
                }
                assertFalse(owned[i].isAlive(), "owned thread did not stop: " + owned[i].getName() + " " + Arrays.toString(owned[i].getStackTrace()));
            }
            if (!this.failures.isEmpty()) {
                throw new AssertionError("Neta shutdown failure", this.failures.peek());
            }
        }
    }
}
