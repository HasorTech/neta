/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.stream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.alpn.server.ALPNServerConnectionFactory;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.frames.PingFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.http2.frames.SettingsFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2StreamAdmissionInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean secure;

    public Http2StreamAdmissionInteropTest(boolean secure) {
        this.secure = secure;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyCompletionAndResetReleaseConcurrentStreamCredit() throws Exception {
        try (Endpoint endpoint = new Endpoint(1)) {
            endpoint.send(1);
            endpoint.send(3);
            endpoint.send(5);
            endpoint.clientBarrier();
            endpoint.assertRequests(1);
            endpoint.respond(1);
            endpoint.assertResponse(1);
            endpoint.clientBarrier();
            endpoint.assertRequests(1, 3);
            endpoint.session().getStream(3).reset(new ResetFrame(3, 8), endpoint.callback());
            assertEquals(Long.valueOf(3), endpoint.resets.poll(5, TimeUnit.SECONDS));
            endpoint.clientBarrier();
            endpoint.assertRequests(1, 3, 5);
            endpoint.respond(5);

            endpoint.assertResponse(5);
            endpoint.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettySettingsZeroIncreaseAndReductionControlNewRequests() throws Exception {
        try (Endpoint endpoint = new Endpoint(0)) {
            endpoint.send(1);
            endpoint.send(3);
            endpoint.send(5);
            endpoint.clientBarrier();
            endpoint.assertRequests();
            endpoint.limit(2);
            endpoint.assertRequests(1, 3);
            endpoint.limit(1);
            endpoint.assertRequests(1, 3);
            endpoint.respond(1);
            endpoint.assertResponse(1);
            endpoint.clientBarrier();
            endpoint.assertRequests(1, 3);
            endpoint.respond(3);
            endpoint.assertResponse(3);
            endpoint.clientBarrier();
            endpoint.assertRequests(1, 3, 5);
            endpoint.respond(5);

            endpoint.assertResponse(5);
            endpoint.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void jettyGoawayRefusesQueuedAndFutureRequestsButKeepsAcceptedResponse() throws Exception {
        try (Endpoint endpoint = new Endpoint(1)) {
            endpoint.send(1);
            endpoint.send(3);
            endpoint.clientBarrier();

            endpoint.assertRequests(1);
            assertTrue(endpoint.session().close(0, "draining", endpoint.callback()));
            assertEquals(Long.valueOf(1), endpoint.goaways.poll(5, TimeUnit.SECONDS));
            assertEquals(Long.valueOf(3), endpoint.refused.poll(5, TimeUnit.SECONDS));
            endpoint.send(5);
            assertEquals(Long.valueOf(5), endpoint.refused.poll(5, TimeUnit.SECONDS));
            endpoint.clientBarrier();
            endpoint.assertRequests(1);
            endpoint.respond(1);

            endpoint.assertResponse(1);
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final Server                          server      = new Server();
        private final NetManager                      neta        = new NetManager();
        private final CompletableFuture<Session>      connected   = new CompletableFuture<>();
        private final Queue<Integer>                  requests    = new ConcurrentLinkedQueue<>();
        private final Queue<Throwable>                errors      = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<FullHttpResponse> responses   = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>             pongs       = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>             serverPongs = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>             resets      = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>             refused     = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>             goaways     = new LinkedBlockingQueue<>();
        private final NetChannel                      channel;
        private       long                            ping;

        private Endpoint(int initialLimit) throws Exception {
            try {
                InteropTls tls = secure ? new InteropTls() : null;
                ServerSessionListener listener = new ServerSessionListener.Adapter() {
                    @Override
                    public Map<Integer, Integer> onPreface(Session session) {
                        connected.complete(session);
                        return Map.of(SettingsFrame.MAX_CONCURRENT_STREAMS, initialLimit);
                    }

                    @Override
                    public Stream.Listener onNewStream(Stream stream, HeadersFrame frame) {
                        requests.add(stream.getId());
                        return new Stream.Listener.Adapter();
                    }

                    @Override
                    public void onPing(Session session, PingFrame frame) {
                        if (frame.isReply()) {
                            serverPongs.add(ByteBuffer.wrap(frame.getPayload()).getLong());
                        }
                    }

                    @Override
                    public void onFailure(Session session, Throwable failure) {
                        errors.add(failure);
                    }
                };
                RawHTTP2ServerConnectionFactory h2 = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), listener);
                h2.setMaxConcurrentStreams(initialLimit);
                ServerConnector connector;
                if (secure) {
                    SslContextFactory.Server ssl = new SslContextFactory.Server();
                    ssl.setSslContext(tls.serverContext);
                    ALPNServerConnectionFactory alpn = new ALPNServerConnectionFactory("h2");
                    connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, alpn.getProtocol()), alpn, h2);
                } else {
                    connector = new ServerConnector(this.server, h2);
                }
                connector.setHost("127.0.0.1");
                connector.setPort(0);
                this.server.addConnector(connector);
                this.server.start();

                this.channel = this.neta.connectSync(new InetSocketAddress("127.0.0.1", connector.getLocalPort()), ctx -> {
                    if (secure) {
                        SslConfig config = tls.netaConfig(false, "h2");
                        config.setPeerHost("localhost");
                        config.setEndpointAlgorithm("HTTPS");
                        ctx.addLast("ssl", new SslDuplex(config));
                    }

                    ctx.addLast("frame", new Http2FrameDuplex(false));
                    ctx.addLast("message", new Http2ObjectDuplex(false));
                    ctx.addLast("aggregate", new HttpClientDuplexAggregator());
                    ctx.addLastDecoder("capture", new ProtoHandler<FullHttpResponse, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                if (secure) {
                                    assertEquals("h2", context.context(SslContext.class).getApplicationProtocol());
                                }
                                responses.add(src.takeMessage());
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event) {
                            Object data = event.getData();
                            if (data instanceof Http2PongEvent) {
                                byte[] payload = new byte[8];
                                ((Http2PongEvent) data).getData().getBytes(0, payload, 0, 8);
                                pongs.add(ByteBuffer.wrap(payload).getLong());
                            } else if (data instanceof Http2ResetEvent reset) {
                                if (reset.errorCode() == Http2ErrorCode.REFUSED_STREAM) {
                                    refused.add(reset.streamId());
                                } else {
                                    resets.add(reset.streamId());
                                }
                            } else if (data instanceof Http2GoawayEvent) {
                                goaways.add(((Http2GoawayEvent) data).lastAcceptedId());
                            }
                            if (data instanceof AbstractHttp2Event) {
                                ((AbstractHttp2Event) data).release();
                                return false;
                            }

                            return true;
                        }
                    });
                }, TcpProvider.newConfig());
                this.channel.subscribe(payload -> !payload.isSuccess(), SubscribeMode.SYNC, payload -> this.errors.add(payload.getError()));
                this.clientBarrier();
            } catch (Exception | AssertionError e) {
                close();
                throw e;
            }
        }

        private Session session() throws Exception {
            return this.connected.get(5, TimeUnit.SECONDS);
        }

        private Callback callback() {
            return Callback.from(() -> {
            }, this.errors::add);
        }

        private void send(int stream) throws Exception {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/admission");
            request.scheme("https");
            request.streamId(stream);
            request.addHeader("host", "localhost");
            this.channel.sendData(request).get(5, TimeUnit.SECONDS);
        }

        private void clientBarrier() throws Exception {
            long token = ++this.ping;
            this.channel.fireEvent(Http2PingEvent.class, new Http2PingEvent(0, ByteBuf.wrap(ByteBuffer.allocate(8).putLong(token).array())));
            assertEquals(Long.valueOf(token), this.pongs.poll(5, TimeUnit.SECONDS), "PING ACK missing: " + this.errors);
        }

        private void limit(int limit) throws Exception {
            this.session().settings(new SettingsFrame(Map.of(SettingsFrame.MAX_CONCURRENT_STREAMS, limit), false), this.callback());
            long token = ++this.ping;
            this.session().ping(new PingFrame(ByteBuffer.allocate(8).putLong(token).array(), false), this.callback());
            assertEquals(Long.valueOf(token), this.serverPongs.poll(5, TimeUnit.SECONDS));
            this.clientBarrier();
        }

        private void respond(int stream) throws Exception {
            Stream remote = this.session().getStream(stream);
            assertNotNull(remote, "Jetty did not accept stream " + stream);
            MetaData.Response response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields());
            remote.headers(new HeadersFrame(stream, response, null, true), this.callback());
        }

        private void assertResponse(long stream) throws Exception {
            FullHttpResponse response = this.responses.poll(5, TimeUnit.SECONDS);
            assertNotNull(response, "response missing: " + this.errors);
            try {
                assertFalse(response.isBad(), response.toString());
                assertEquals(stream, response.streamId());
                assertEquals(200, response.status().code());
                assertEquals(HttpVersion.HTTP_2_0, response.protocolVersion());
            } finally {
                response.release();
            }
        }

        private void assertRequests(Integer... expected) {
            assertEquals(Arrays.asList(expected), List.copyOf(this.requests));
        }

        private void assertHealthy() {
            assertTrue(this.errors.isEmpty(), this.errors.toString());
            assertFalse(this.channel.isClose());
        }

        @Override
        public void close() throws Exception {
            try {
                this.neta.shutdown();
                FullHttpResponse response;
                while ((response = this.responses.poll()) != null) {
                    response.release();
                }
            } finally {
                this.server.stop();
                this.server.join();
            }
        }
    }
}
