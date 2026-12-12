/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Vector;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.bouncycastle.tls.*;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.FuturePromise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Tag("tls-without-icu")
@ParameterizedClass(name = "tls={0},http={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpsSniInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (String tls : new String[] { "TLSv1.2", "TLSv1.3" }) {
            for (HttpVersion http : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                values.add(new Object[] { tls, http });
            }
        }

        return values;
    }

    private final String      protocol;
    private final HttpVersion version;
    private final InteropTls  tls;

    public HttpsSniInteropTest(String protocol, HttpVersion version) throws Exception {
        this.protocol = protocol;
        this.version = version;
        this.tls = new InteropTls();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void singleLabelNameRemainsAccepted() throws Exception {
        verify("localhost", "localhost", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void exactDottedNameIsAccepted() throws Exception {
        verify("one.example", "one.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void dnsNameMatchingIgnoresCase() throws Exception {
        verify("OnE.ExAmPlE", "one.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitAsciiALabelIsAccepted() throws Exception {
        verify("xn--bcher-kva.example", "xn--bcher-kva.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aDotCannotMatchAnotherLabelCharacter() throws Exception {
        verify("one.example", "oneXexample", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void differentNameIsRejectedBeforeHttpDispatch() throws Exception {
        verify("one.example", "two.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void configuredNameIsNotARegularExpression() throws Exception {
        verify("local(host)", "localhost", false, IllegalArgumentException.class);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unicodeSharpSNameMatchesOnlyItsModernALabel() throws Exception {
        verify("fa\u00df.example", "xn--fa-hia.example", true);
        verify("fa\u00df.example", "fass.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unicodeFinalSigmaNameMatchesOnlyItsModernALabel() throws Exception {
        verify("\u03c2.example", "xn--3xa.example", true);
        verify("\u03c2.example", "xn--4xa.example", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unconfiguredServerDoesNotRestrictSni() throws Exception {
        verify(null, "one.example", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void changedSniOnSameEndpointIsRejected() throws Exception {
        AtomicReference<SSLEngine> engine = new AtomicReference<>();
        try (NetaServer server = new NetaServer("one.example")) {
            try {
                assertEquals("sni-ok", request(server, clientFactory("one.example", engine)));
            } catch (Exception failure) {
                throw new AssertionError("first SNI probe failed: " + server.events, failure);
            }
            assertEquals("one.example", server.offeredNames.poll(5, TimeUnit.SECONDS));
            try {
                String response = request(server, clientFactory("two.example", engine));
                fail("changed SNI was accepted: response=" + response + ", configured=" + engine.get().getSSLParameters().getServerNames() + ", observed=" + server.context.get().getSniHostName() + ", wire=" + server.offeredNames.poll(5, TimeUnit.SECONDS));
            } catch (ExecutionException failure) {
                assertHandshakeFailure(failure);
                assertEquals(1, server.requests.get());
            }
            assertEquals("two.example", server.offeredNames.poll(5, TimeUnit.SECONDS));
            try {
                Long rejectedChannel = server.helloChannels.get("two.example");
                assertNotNull(rejectedChannel, "rejected ClientHello has no connection");
                assertHandshakeFailure(server.channelErrors.get(rejectedChannel).get(5, TimeUnit.SECONDS));
            } catch (AssertionError failure) {
                throw new AssertionError("SNI rejection events: " + server.events, failure);
            }
            assertEquals(List.of(new SNIHostName("two.example")), engine.get().getSSLParameters().getServerNames());
        }
    }

    private String application() {
        return this.version == HttpVersion.HTTP_2_0 ? "h2" : "http/1.1";
    }

    private void verify(String expected, String offered, boolean accepted) throws Exception {
        verify(expected, offered, accepted, SSLHandshakeException.class);
    }

    private SslContextFactory.Client clientFactory(String offered, AtomicReference<SSLEngine> engine) throws Exception {
        SslContextFactory.Client ssl = new SslContextFactory.Client() {
            @Override
            public void customize(SSLEngine value) {
                super.customize(value);
                SSLParameters parameters = value.getSSLParameters();
                parameters.setApplicationProtocols(new String[] { application() });
                value.setSSLParameters(parameters);
                engine.set(value);
            }
        };
        // JSSE resumption can reuse the cached SNI despite different engine parameters.
        SSLContext clientContext = SSLContext.getInstance("TLS");
        clientContext.init(null, new TrustManager[] { this.tls.trustManager }, null);
        ssl.setSslContext(clientContext);
        ssl.setIncludeProtocols(this.protocol);
        ssl.setEndpointIdentificationAlgorithm("HTTPS");
        ssl.setSNIProvider((value, names) -> List.of(new SNIHostName(offered)));
        return ssl;
    }

    private void verify(String expected, String offered, boolean accepted, Class<? extends Throwable> serverFailureType) throws Exception {
        AtomicReference<SSLEngine> engine = new AtomicReference<>();
        SslContextFactory.Client ssl = clientFactory(offered, engine);

        try (NetaServer server = new NetaServer(expected)) {
            if (accepted) {
                AtomicInteger checked = new AtomicInteger();
                assertEquals("sni-ok", request(server, ssl, () -> {
                    assertEquals(1, server.requests.get());
                    assertFalse(server.error.isDone(), "unexpected server error: " + server.error.getNow(null));
                    assertEquals(this.protocol, engine.get().getSession().getProtocol());
                    assertEquals(application(), engine.get().getApplicationProtocol());
                    assertEquals(this.protocol, server.context.get().getProtocol());
                    assertEquals(application(), server.context.get().getApplicationProtocol());
                    checked.incrementAndGet();
                }));
                assertEquals(1, checked.get(), "SNI acceptance must be checked before client teardown");
            } else {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> request(server, ssl));
                if (serverFailureType == SSLHandshakeException.class) {
                    assertHandshakeFailure(failure);
                }
                Throwable cause = server.error.get(5, TimeUnit.SECONDS);
                while (cause != null && !serverFailureType.isInstance(cause))
                    cause = cause.getCause();
                assertNotNull(cause, "unexpected server failure");
                server.closed.get(5, TimeUnit.SECONDS);
                assertEquals(0, server.requests.get(), "rejected SNI reached HTTP dispatch");
            }
            assertEquals(List.of(new SNIHostName(offered)), engine.get().getSSLParameters().getServerNames());
            if (accepted || serverFailureType == SSLHandshakeException.class) {
                assertEquals(offered, server.offeredNames.poll(5, TimeUnit.SECONDS), "the peer must send the intended name on the wire");
            }

            assertEquals("localhost", engine.get().getPeerHost());
            assertEquals("HTTPS", engine.get().getSSLParameters().getEndpointIdentificationAlgorithm());
        }
    }

    private String request(NetaServer server, SslContextFactory.Client ssl) throws Exception {
        return request(server, ssl, () -> {
        });
    }

    private String request(NetaServer server, SslContextFactory.Client ssl, Runnable verifyResponse) throws Exception {
        int port = server.port;
        if (this.version != HttpVersion.HTTP_2_0) {
            HttpClient client = new HttpClient(ssl);
            client.setConnectTimeout(5000);
            try {
                client.start();
                org.eclipse.jetty.http.HttpVersion wireVersion = this.version == HttpVersion.HTTP_1_0 ? org.eclipse.jetty.http.HttpVersion.HTTP_1_0 : org.eclipse.jetty.http.HttpVersion.HTTP_1_1;
                ContentResponse response = client.newRequest("https://localhost:" + port + "/sni").version(wireVersion).timeout(5, TimeUnit.SECONDS).send();
                assertEquals(200, response.getStatus());
                assertEquals(wireVersion, response.getVersion());
                // Client teardown can close TCP without delivering TLS close_notify.
                verifyResponse.run();
                return response.getContentAsString();
            } finally {
                client.stop();
            }
        }
        HTTP2Client client = new HTTP2Client();
        client.setProtocols(List.of("h2"));
        client.addBean(ssl);
        try {
            client.start();
            FuturePromise<Session> connected = new FuturePromise<>();
            client.connect(ssl, new InetSocketAddress("localhost", port), new Session.Listener.Adapter(), connected);
            Session session = connected.get(5, TimeUnit.SECONDS);
            FuturePromise<Stream> opened = new FuturePromise<>();
            CompletableFuture<String> response = new CompletableFuture<>();
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            AtomicInteger status = new AtomicInteger();
            MetaData.Request request = new MetaData.Request("GET", new HttpURI("https://localhost:" + port + "/sni"), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
            session.newStream(new HeadersFrame(request, null, true), opened, new Stream.Listener.Adapter() {
                @Override
                public void onHeaders(Stream stream, HeadersFrame frame) {
                    server.events.add("peer headers stream=" + stream.getId() + " end=" + frame.isEndStream());
                    if (frame.getMetaData() instanceof MetaData.Response) {
                        status.set(((MetaData.Response) frame.getMetaData()).getStatus());
                    }
                    if (frame.isEndStream()) {
                        response.complete(body.toString(StandardCharsets.UTF_8));
                    }
                }

                @Override
                public void onData(Stream stream, DataFrame frame, Callback callback) {
                    server.events.add("peer data stream=" + stream.getId() + " end=" + frame.isEndStream());
                    ByteBuffer data = frame.getData();
                    byte[] bytes = new byte[data.remaining()];
                    data.get(bytes);
                    body.writeBytes(bytes);
                    callback.succeeded();
                    if (frame.isEndStream()) {
                        response.complete(body.toString(StandardCharsets.UTF_8));
                    }
                }
            });
            opened.get(5, TimeUnit.SECONDS);
            String result;
            try {
                result = response.get(5, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException failure) {
                ByteArrayOutputStream dump = new ByteArrayOutputStream();
                try (java.io.PrintStream output = new java.io.PrintStream(dump, true, StandardCharsets.UTF_8)) {
                    for (NetChannel channel : server.channels)
                        channel.printStackTrace(output);
                    for (SslContext serverSsl : server.contexts.values()) {
                        synchronized (serverSsl.getChannel()) {
                            output.println(tlsSnapshot(serverSsl));
                        }
                    }
                }
                throw new AssertionError("SNI response timeout: " + server.events + "\n" + dump.toString(StandardCharsets.UTF_8), failure);
            }
            assertEquals(200, status.get());
            verifyResponse.run();
            return result;
        } finally {
            client.stop();
        }
    }

    private static void assertHandshakeFailure(Throwable failure) {
        Throwable cause = failure;
        while (cause != null && !(cause instanceof SSLHandshakeException))
            cause = cause.getCause();
        assertNotNull(cause, "not a TLS handshake rejection: " + failure);
    }

    private static String tlsSnapshot(SslContext ssl) {
        return "TLS channel=" + ssl.getChannel().getChannelId() + " ready=" + ssl.isReady() + " protocol=" + ssl.getProtocol() + " alpn=" + ssl.getApplicationProtocol() + " sni=" + ssl.getSniHostName() + " inputClosed=" + ssl.getChannel().isInputClosed() + " outputClosed=" + ssl.getChannel().isOutputClosed();
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager                                            manager       = new NetManager();
        private final AtomicInteger                                         requests      = new AtomicInteger();
        private final AtomicReference<SslContext>                           context       = new AtomicReference<>();
        private final CompletableFuture<Throwable>                          error         = new CompletableFuture<>();
        private final CompletableFuture<Void>                               closed        = new CompletableFuture<>();
        private final LinkedBlockingQueue<String>                           offeredNames  = new LinkedBlockingQueue<>();
        private final ConcurrentLinkedQueue<String>                         events        = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<NetChannel>                     channels      = new ConcurrentLinkedQueue<>();
        private final ConcurrentHashMap<Long, CompletableFuture<Throwable>> channelErrors = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, Long>                       helloChannels = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Long, SslContext>                   contexts      = new ConcurrentHashMap<>();
        private final int                                                   port;

        private NetaServer(String expectedSni) throws Exception {
            SslConfig config = tls.netaConfig(true, application());
            config.setProtocols(new String[] { protocol });
            config.setSniHostName(expectedSni);
            ProtoConfig limits = new ProtoConfig();
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> {
                    long channelId = stack.getChannel().getChannelId();
                    channelErrors.put(channelId, new CompletableFuture<>());
                    channels.add((NetChannel) stack.getChannel());
                    stack.getChannel().onClose(channel -> {
                        events.add("closed channel=" + channelId);
                        closed.complete(null);
                    });
                    stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> recordError(channelId, payload.getError()));
                    stack.addLastDecoder("client-hello-observer", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                        private final ByteArrayOutputStream captured = new ByteArrayOutputStream();
                        private       boolean               complete;

                        @Override
                        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws IOException {
                            while (src.hasMore()) {
                                ByteBuf input = src.takeMessage();
                                try {
                                    if (!this.complete) {
                                        byte[] fragment = new byte[input.readableBytes()];
                                        input.getBytes(input.readerIndex(), fragment);
                                        assertTrue(this.captured.size() + fragment.length <= 65536, "bounded ClientHello capture");
                                        this.captured.writeBytes(fragment);
                                        byte[] bytes = this.captured.toByteArray();
                                        if (bytes.length >= 5) {
                                            ByteArrayInputStream record = new ByteArrayInputStream(bytes);
                                            assertEquals(ContentType.handshake, TlsUtils.readUint8(record));
                                            TlsUtils.readVersion(record);
                                            int length = TlsUtils.readUint16(record);
                                            if (record.available() >= length) {
                                                ByteArrayInputStream handshake = new ByteArrayInputStream(TlsUtils.readFully(length, record));
                                                assertEquals(HandshakeType.client_hello, TlsUtils.readUint8(handshake));
                                                assertEquals(TlsUtils.readUint24(handshake), handshake.available(), "JSSE's initial ClientHello fits one record");
                                                ClientHello hello = ClientHello.parse(handshake, null);
                                                Vector<ServerName> names = TlsExtensionsUtils.getServerNameExtensionClient(hello.getExtensions());
                                                assertNotNull(names);
                                                assertEquals(1, names.size());
                                                String offered = new String(names.get(0).getNameData(), StandardCharsets.US_ASCII);
                                                events.add("hello channel=" + channelId + " name=" + offered);
                                                helloChannels.put(offered, channelId);
                                                offeredNames.add(offered);
                                                this.complete = true;
                                            }
                                        }
                                    }
                                    assertTrue(dst.offerMessage(input), "ClientHello observer lost input: channel=" + channelId);
                                } catch (IOException | RuntimeException | Error failure) {
                                    input.release();
                                    recordError(channelId, failure);
                                    throw failure;
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                    stack.addLast("tls", limits, new SslDuplex(config) {
                        @Override
                        public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                            super.onInit(name, rcvSize, sndSize, ctx);
                            context.set(ctx.context(SslContext.class));
                            contexts.put(channelId, ctx.context(SslContext.class));
                        }
                    });
                    if (version == HttpVersion.HTTP_2_0) {
                        stack.addLast("frames", limits, new Http2FrameDuplex(true));
                        stack.addLast("objects", limits, new Http2ObjectDuplex(true));
                        stack.addLast("aggregate", limits, new HttpServerDuplexAggregator());
                    } else {
                        stack.addLast("http", limits, new HttpServerDuplex());
                        stack.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    }
                    stack.addLastDecoder("reply", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                HttpObject object = src.takeMessage();
                                try {
                                    if (object instanceof FullHttpRequest request) {
                                        requests.incrementAndGet();
                                        events.add("request channel=" + channelId);
                                        FullHttpResponse reply = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap("sni-ok".getBytes(StandardCharsets.UTF_8)));
                                        reply.streamId(request.streamId());
                                        reply.addHeader(HttpHeaderNames.CONTENT_LENGTH, "6");
                                        ctx.sendData(reply).onFailed(done -> recordError(channelId, done.getCause()));
                                    }
                                } finally {
                                    object.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig()).getListenPort();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void recordError(long channelId, Throwable failure) {
            this.events.add("error channel=" + channelId + " cause=" + failure);
            this.channelErrors.get(channelId).complete(failure);
            this.error.complete(failure);
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
        }
    }
}
