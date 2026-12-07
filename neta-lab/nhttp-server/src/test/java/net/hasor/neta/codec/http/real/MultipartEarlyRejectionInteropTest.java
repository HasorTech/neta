/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.*;
import okio.BufferedSink;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class MultipartEarlyRejectionInteropTest {
    private static       ServletInteropTls tls;
    private static final String            PART = "--b\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n";

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (String version : new String[] { "HTTP/1.0", "HTTP/1.1", "HTTP/2" })
                cases.add(new Object[] { transport, version });
        }

        return cases;
    }

    private final String transport;
    private final String version;

    public MultipartEarlyRejectionInteropTest(String transport, String version) {
        this.transport = transport;
        this.version = version;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerOverflowDoesNotWaitForTheHeaderOrBodyTerminator() throws Exception {
        verify("--b\r\nX-Long: " + "x".repeat(65), 2);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void partCountOverflowDoesNotWaitForTheNextPartHeaders() throws Exception {
        verify(PART + "--b\r\n", 1);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void laterHeaderOverflowRejectsAfterAnEarlierPartWasCreated() throws Exception {
        verify(PART + "--b\r\nX-Long: " + "x".repeat(65), 2);
    }

    private void verify(String prefix, int maxParts) throws Exception {
        try (Peer peer = new Peer(new MultipartLimits(64, maxParts))) {
            if (StringUtils.equals(this.version, "HTTP/2")) {
                verifyHttp2(peer, prefix);
            } else {
                try (Socket socket = peer.connect()) {
                    String wire = "POST /reject " + this.version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + "Content-Type: multipart/form-data; boundary=b\r\nContent-Length: 65536\r\n\r\n" + prefix;
                    socket.getOutputStream().write(wire.getBytes(StandardCharsets.US_ASCII));
                    socket.getOutputStream().flush();

                    ParsedResponse response = readToEof(socket);
                    assertEquals(413, response.status);
                    assertEquals(this.version, response.version);
                    assertEquals("close", response.connection);
                    assertEquals(1, response.completed);
                    assertEquals(response.body.length(), response.length);
                    assertTrue(response.body.toString().contains("413"), response.body.toString());
                }
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals("available", response.body().string());
                }
            }

            Throwable rejection = peer.rejected.get(3, TimeUnit.SECONDS);
            assertInstanceOf(HttpProtocolException.class, rejection, String.valueOf(rejection));
            assertEquals(413, ((HttpProtocolException) rejection).statusCode());
        }
    }

    private void verifyHttp2(Peer peer, String prefix) throws Exception {
        Future<String> sibling = peer.calls.submit(() -> {
            try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/held")).build()).execute()) {
                assertEquals(200, response.code());
                assertEquals(peer.protocol, response.protocol());
                return response.body().string();
            }
        });
        Call rejected = peer.client.newCall(new Request.Builder().url(peer.url("/reject")).post(new RequestBody() {
            @Override
            public MediaType contentType() {
                return MediaType.get("multipart/form-data; boundary=b");
            }

            @Override
            public long contentLength() {
                return 65536;
            }

            @Override
            public boolean isDuplex() {
                return true;
            }

            @Override
            public void writeTo(BufferedSink sink) throws IOException {
                sink.writeUtf8(prefix);
                sink.flush();
                // Deliberately leave the duplex sink open: no END_STREAM or remaining payload is sent.
            }
        }).build());

        try {
            assertTrue(peer.siblingStarted.await(3, TimeUnit.SECONDS));
            try (Response response = rejected.execute()) {
                assertEquals(413, response.code());
                assertEquals(peer.protocol, response.protocol());
                if (peer.secure) {
                    assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                }

                assertTrue(response.body().string().contains("413"));
                assertFalse(sibling.isDone(), "active sibling must survive rejection");
                try (Response probe = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    assertEquals(200, probe.code());
                    assertEquals("available", probe.body().string());
                }

                peer.releaseSibling.countDown();

                assertEquals("sibling", sibling.get(3, TimeUnit.SECONDS));
                assertEquals(3, peer.connections.size());
                for (Connection connection : peer.connections)
                    assertSame(peer.connections.get(0), connection);
            }
        } finally {
            peer.releaseSibling.countDown();
            rejected.cancel();
        }
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer               server         = new NetaHttpServer().http2(true).bodyQueueCapacity(2).maxChunkSize(32);
        private final CompletableFuture<Throwable> rejected       = new CompletableFuture<>();
        private final CountDownLatch               siblingStarted = new CountDownLatch(1);
        private final CountDownLatch               releaseSibling = new CountDownLatch(1);
        private final ExecutorService              calls          = Executors.newSingleThreadExecutor();
        private final List<Connection>             connections    = new CopyOnWriteArrayList<>();
        private final boolean                      secure         = !StringUtils.equals(transport, "TCP");
        private final Protocol                     protocol       = StringUtils.equals(version, "HTTP/2") ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
        private final OkHttpClient                 client;
        private final NetListen                    listener;

        private Peer(MultipartLimits limits) throws Exception {
            this.server.multipartLimits(limits).addServlet("/*", new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    try {
                        request.getFileUploads();
                        rejected.complete(null);
                        response.write("unexpected-success");
                    } catch (RuntimeException failure) {
                        rejected.complete(failure);
                        throw failure;
                    }
                }

                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    if (StringUtils.equals(request.getRequestURI(), "/held")) {
                        siblingStarted.countDown();
                        try {
                            if (!releaseSibling.await(10, TimeUnit.SECONDS)) {
                                throw new IOException("Sibling not released by test");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                        response.write("sibling");
                    } else {
                        response.write("available");
                    }
                }
            });

            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).callTimeout(8, TimeUnit.SECONDS).eventListener(new EventListener() {
                @Override
                public void connectionAcquired(Call call, Connection connection) {
                    connections.add(connection);
                }
            });
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(StringUtils.equals(version, "HTTP/2") ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(this.protocol));
            }
            this.client = builder.build();
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
            } catch (Throwable failure) {
                close();
                throw failure;
            }
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path;
        }

        private Socket connect() throws Exception {
            Socket socket = new Socket();
            try {
                socket.connect(new InetSocketAddress("localhost", this.listener.getListenPort()), 3000);
                socket.setSoTimeout(5000);
                if (this.secure) {
                    SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(socket, "localhost", this.listener.getListenPort(), true);
                    socket = encrypted;
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "http/1.1" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();
                    assertEquals(transport, encrypted.getSession().getProtocol());
                }
                socket.setSoTimeout(5000);
                return socket;
            } catch (Throwable failure) {
                socket.close();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            this.releaseSibling.countDown();
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();
            this.server.stop();
            this.calls.shutdownNow();
            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static ParsedResponse readToEof(Socket socket) throws IOException {
        ParsedResponse response = new ParsedResponse();
        HttpParser parser = new HttpParser(response);
        byte[] bytes = new byte[7];
        int count;
        while ((count = socket.getInputStream().read(bytes)) != -1) {
            assertEquals(0, response.completed, "bytes after final response");
            ByteBuffer data = ByteBuffer.wrap(bytes, 0, count);
            while (data.hasRemaining()) {
                int before = data.position();
                parser.parseNext(data);

                assertTrue(data.position() > before);
                assertFalse(parser.isComplete() && data.hasRemaining());
            }
        }

        parser.atEOF();
        parser.parseNext(ByteBuffer.allocate(0));
        return response;
    }

    private static final class ParsedResponse implements HttpParser.ResponseHandler {
        private final StringBuilder body   = new StringBuilder();
        private       int           status;
        private       int           completed;
        private       String        version;
        private       String        connection;
        private       long          length = -1;

        @Override
        public boolean startResponse(HttpVersion version, int status, String reason) {
            this.version = version.asString();
            this.status = status;
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
            if (StringUtils.equalsIgnoreCase(field.getName(), "content-length")) {
                this.length = field.getLongValue();
            }
            if (StringUtils.equalsIgnoreCase(field.getName(), "connection")) {
                this.connection = field.getValue();
            }
        }

        @Override
        public boolean content(ByteBuffer content) {
            this.body.append(StandardCharsets.UTF_8.decode(content));
            return false;
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.completed++;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("Truncated rejection response");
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
