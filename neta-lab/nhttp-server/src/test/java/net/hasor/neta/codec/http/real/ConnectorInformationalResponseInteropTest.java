/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.*;
import okhttp3.*;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.Header;
import okhttp3.internal.http2.Http2Connection;
import okhttp3.internal.http2.Http2Stream;
import okio.BufferedSource;
import okio.Okio;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ConnectorInformationalResponseInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;
    private final  boolean           http2;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    public ConnectorInformationalResponseInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void earlyHintsAllowFinalResponseAndConnectionReuse() throws Exception {
        verify(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamingFlagDoesNotAddContentToEarlyHints() throws Exception {
        verify(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void independentParsersObserveBothEarlyHintsBeforeTheFinalResponse() throws Exception {
        verify(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void independentParsersObserveNoBodyOrFramingOnStreamingEarlyHints() throws Exception {
        verify(true, true);
    }

    private void verify(boolean streaming, boolean wire) throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        Protocol protocol = this.http2 ? secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE : Protocol.HTTP_1_1;
        NetManager manager = new NetManager();
        Connector connector = secure ? new HttpsConnector(null) : new HttpConnector(null);
        AtomicReference<Throwable> serverFailure = new AtomicReference<>();
        List<Connection> connections = new CopyOnWriteArrayList<>();
        ServerConfig.Builder config = ServerConfig.builder().http2(this.http2);

        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).callTimeout(5, TimeUnit.SECONDS).eventListener(new EventListener() {
            @Override
            public void connectionAcquired(Call call, Connection connection) {
                connections.add(connection);
            }
        }).protocols(this.http2 && secure ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(protocol));
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.transport });
            config.ssl(ssl);
            builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        }
        OkHttpClient client = builder.build();
        try {
            connector.start(manager, new InetSocketAddress("127.0.0.1", 0), config.build(), new RequestDispatchCallback() {
                @Override
                public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink sink, NetChannel channel, boolean secure) {
                    DefaultHttpHeaders reply = new DefaultHttpHeaders();
                    try {
                        if (StringUtils.equals(line.uri(), "/hints")) {
                            reply.setHeader("link", "</style.css>; rel=preload");
                            sink.sendHeaders(103, reply, streaming);
                            if (wire) {
                                sink.sendHeaders(103, reply, streaming);
                            }
                            reply.removeHeader("link");
                        }
                        byte[] bytes = line.uri().getBytes(StandardCharsets.US_ASCII);
                        reply.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(bytes.length));
                        sink.sendHeaders(200, reply, false);
                        sink.sendContent(ByteBuf.wrap(bytes), true);
                    } catch (Throwable failure) {
                        serverFailure.compareAndSet(null, failure);
                        channel.closeNow();
                    } finally {
                        reply.release();
                        body.close();
                        if (headers != line) {
                            headers.release();
                        }
                        line.release();
                    }
                }

                @Override
                public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
                    throw new AssertionError("unexpected upgrade");
                }

                @Override
                public void onConnectionOpen(NetChannel channel) {
                }

                @Override
                public void onConnectionClose(NetChannel channel) {
                }
            });
            if (wire) {
                verifyWire(connector.getLocalAddress().getPort(), secure);
                assertNull(serverFailure.get());
                return;
            }

            String base = (secure ? "https" : "http") + "://localhost:" + connector.getLocalAddress().getPort();
            for (String path : new String[] { "/hints", "/probe" }) {
                try (Response response = client.newCall(new Request.Builder().url(base + path).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(protocol, response.protocol());
                    assertEquals(path, response.body().string());
                    assertNull(response.header("link"));
                    if (secure) {
                        assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                    }
                } catch (Exception failure) {
                    assertNull(serverFailure.get(), "connector response failure");
                    throw failure;
                }
            }

            assertNull(serverFailure.get());
            assertEquals(2, connections.size());
            assertSame(connections.get(0), connections.get(1));
        } finally {
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            connector.stop();
            manager.shutdown();
        }
    }

    private void verifyWire(int port, boolean secure) throws Exception {
        try (Socket socket = secure ? tls.client.getSocketFactory().createSocket("localhost", port) : new Socket("localhost", port)) {
            socket.setSoTimeout(5000);
            if (socket instanceof SSLSocket ssl) {
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setProtocols(new String[] { this.transport });
                parameters.setApplicationProtocols(new String[] { this.http2 ? "h2" : "http/1.1" });
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();

                assertEquals(this.transport, ssl.getSession().getProtocol());
                assertEquals(this.http2 ? "h2" : "http/1.1", ssl.getApplicationProtocol());
            }

            if (this.http2) {
                socket.setSoTimeout(0);
                try (Http2Connection connection = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build()) {
                    connection.start();
                    for (String path : new String[] { "/hints", "/probe" }) {
                        Http2Stream stream = connection.newStream(List.of(new Header(":method", "GET"), new Header(":path", path), new Header(":scheme", secure ? "https" : "http"), new Header(":authority", "localhost:" + port)), false);
                        stream.readTimeout().timeout(5, TimeUnit.SECONDS);
                        connection.flush();
                        if (StringUtils.equals(path, "/hints")) {
                            for (int i = 0; i < 2; i++) {
                                Headers hints = stream.takeHeaders();
                                assertEquals("103", hints.get(":status"));
                                assertEquals("</style.css>; rel=preload", hints.get("link"));
                                assertNull(hints.get("content-length"));
                                assertNull(hints.get("transfer-encoding"));
                            }
                        }

                        Headers response = stream.takeHeaders();
                        assertEquals("200", response.get(":status"));
                        assertNull(response.get("link"));
                        try (BufferedSource body = Okio.buffer(stream.getSource())) {
                            assertEquals(path, body.readUtf8());
                        }
                    }
                }
            } else {
                for (String path : new String[] { "/hints", "/probe" }) {
                    socket.getOutputStream().write(("GET " + path + " HTTP/1.1\r\nHost: localhost:" + port + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                    socket.getOutputStream().flush();

                    ParsedResponse response = new ParsedResponse();
                    HttpParser parser = new HttpParser(response);
                    byte[] buffer = new byte[37];

                    while (!response.complete || response.status < 200) {
                        int count = socket.getInputStream().read(buffer);
                        assertTrue(count > 0, "incomplete response");
                        ByteBuffer input = ByteBuffer.wrap(buffer, 0, count);
                        while (input.hasRemaining()) {
                            int before = input.position();
                            parser.parseNext(input);
                            assertTrue(input.position() > before, "Jetty parser made no progress");
                            if (response.complete && response.status < 200) {
                                response.complete = false;
                                parser.reset();
                            }
                        }
                    }

                    assertEquals(StringUtils.equals(path, "/hints") ? List.of(103, 103, 200) : List.of(200), response.statuses);
                    assertEquals(path, response.body.toString(StandardCharsets.US_ASCII));
                }
            }
        }
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final List<Integer>         statuses = new ArrayList<>();
        private final ByteArrayOutputStream body     = new ByteArrayOutputStream();
        private       int                   status;
        private       boolean               complete;
        private       boolean               link;

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            this.status = status;
            this.statuses.add(status);
            this.link = false;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "link")) {
                assertEquals(103, this.status);
                assertEquals("</style.css>; rel=preload", field.getValue());
                this.link = true;
            }
            if (this.status < 200) {
                assertFalse(StringUtils.equalsIgnoreCase(field.getName(), "content-length"));
                assertFalse(StringUtils.equalsIgnoreCase(field.getName(), "transfer-encoding"));
            }
        }

        @Override
        public boolean headerComplete() {
            assertEquals(this.status == 103, this.link);
            return false;
        }

        @Override
        public boolean content(ByteBuffer content) {
            assertEquals(200, this.status);
            byte[] bytes = new byte[content.remaining()];
            content.get(bytes);
            this.body.writeBytes(bytes);
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.complete = true;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("truncated response");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
