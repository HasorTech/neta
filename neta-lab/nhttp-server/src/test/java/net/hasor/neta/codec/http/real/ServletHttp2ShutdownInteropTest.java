/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.internal.http2.*;
import okio.Buffer;
import okio.BufferedSource;
import okio.ByteString;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class ServletHttp2ShutdownInteropTest {
    private static final int               TIMEOUT_SECONDS = 5;
    private static final int               GOAWAY_FRAME    = 0x07;
    private static       ServletInteropTls tls;

    @BeforeAll
    public static void setupTls() throws Exception {
        tls = ServletInteropTls.create();
    }

    @ParameterizedTest
    @ValueSource(strings = { "TCP", "TLSv1.2", "TLSv1.3" })
    @Timeout(20)
    public void stopDrainsExistingAndInFlightStreams(String transport) throws Exception {
        CountDownLatch activeEntered = new CountDownLatch(1);
        CountDownLatch inFlightEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addServlet("/active", delayedServlet(activeEntered, release, "active response", null));
        server.addServlet("/in-flight", delayedServlet(inFlightEntered, release, "in-flight response", null));

        ExecutorService stopper = Executors.newSingleThreadExecutor();
        try {
            InetSocketAddress address = start(server, transport);
            try (Socket socket = connect(address, transport)) {
                boolean secure = !StringUtils.equals("TCP", transport);
                Peer peer = new Peer(socket, "localhost:" + address.getPort(), secure ? "https" : "http");
                peer.request(1, "/active");
                assertTrue(activeEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

                var stopping = stopper.submit(server::stop);
                peer.awaitBufferedGoaway();
                // The stream is already on the wire when the peer processes the shutdown notice.
                peer.request(3, "/in-flight");
                peer.awaitTerminalGoaway();
                assertEquals(List.of(Integer.MAX_VALUE, 3), peer.lastStreamIds);
                assertTrue(inFlightEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                assertFalse(stopping.isDone(), "the accepted servlets are still processing");

                release.countDown();
                peer.readToEof();
                assertEquals(List.of(Integer.MAX_VALUE, 3), peer.lastStreamIds);
                peer.assertResponse(1, "active response");
                peer.assertResponse(3, "in-flight response");
                stopping.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertFalse(server.isRunning());
            }
        } finally {
            finish(server, stopper, release);
        }
    }

    @Test
    @Timeout(20)
    public void stopStillFinishesAnActiveHttp11ServletBeforeDestroyingIt() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch stoppingEvent = new CountDownLatch(1);
        AtomicInteger destroyed = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addServlet("/active", delayedServlet(entered, release, "http1 response", destroyed));
        server.addListener(new ServerListener() {
            @Override
            public void onServerStopping(NetaHttpServer server) {
                stoppingEvent.countDown();
            }
        });

        ExecutorService stopper = Executors.newSingleThreadExecutor();
        try {
            InetSocketAddress address = start(server, "TCP");
            URI url = URI.create("http://127.0.0.1:" + address.getPort() + "/active");
            HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            HttpRequest request = HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(TIMEOUT_SECONDS)).build();
            var response = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
            assertTrue(entered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            var stopping = stopper.submit(server::stop);
            assertTrue(stoppingEvent.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(0, destroyed.get());
            release.countDown();

            var complete = response.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(HttpClient.Version.HTTP_1_1, complete.version());
            assertEquals(200, complete.statusCode());
            assertEquals("http1 response", complete.body());
            stopping.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertFalse(server.isRunning());
            server.stop();
            assertEquals(1, destroyed.get());
        } finally {
            finish(server, stopper, release);
        }
    }

    private static HttpServlet delayedServlet(CountDownLatch entered, CountDownLatch release, String body, AtomicInteger destroyed) {
        return new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                entered.countDown();
                try {
                    if (!release.await(TIMEOUT_SECONDS * 2L, TimeUnit.SECONDS)) {
                        throw new IOException("servlet was not released");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
                response.write(body);
            }

            @Override
            public void destroy() {
                if (destroyed != null) {
                    destroyed.incrementAndGet();
                }
            }
        };
    }

    private static InetSocketAddress start(NetaHttpServer server, String transport) throws Exception {
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        if (StringUtils.equals("TCP", transport)) {
            server.start(address);
        } else {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { transport });
            server.ssl(ssl).startSSL(address);
        }
        return server.getLocalAddress();
    }

    private static Socket connect(InetSocketAddress address, String transport) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(address, TIMEOUT_SECONDS * 1000);
            socket.setSoTimeout(TIMEOUT_SECONDS * 1000);
            if (StringUtils.equals("TCP", transport)) {
                return socket;
            }

            SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(socket, "localhost", address.getPort(), true);
            socket = encrypted;
            SSLParameters parameters = encrypted.getSSLParameters();
            parameters.setProtocols(new String[] { transport });
            parameters.setApplicationProtocols(new String[] { "h2" });
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            encrypted.setSSLParameters(parameters);
            encrypted.startHandshake();
            assertEquals(transport, encrypted.getSession().getProtocol());
            assertEquals("h2", encrypted.getApplicationProtocol());
            return encrypted;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                socket.close();
            } catch (IOException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private static void finish(NetaHttpServer server, ExecutorService stopper, CountDownLatch release) throws InterruptedException {
        release.countDown();
        stopper.shutdown();
        try {
            assertTrue(stopper.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS), "server did not finish stopping");
        } finally {
            stopper.shutdownNow();
            server.stop();
        }
    }

    private static final class Peer implements Http2Reader.Handler {
        private final BufferedSource      source;
        private final Http2Reader         reader;
        private final Http2Writer         writer;
        private final String              authority;
        private final String              scheme;
        private final List<Integer>       lastStreamIds = new ArrayList<>();
        private final Map<Integer, Reply> replies       = Map.of(1, new Reply(), 3, new Reply());

        private Peer(Socket socket, String authority, String scheme) throws IOException {
            this.source = Okio.buffer(Okio.source(socket));
            this.reader = new Http2Reader(this.source, true);
            this.writer = new Http2Writer(Okio.buffer(Okio.sink(socket)), true);
            this.authority = authority;
            this.scheme = scheme;
            this.writer.connectionPreface();
            this.writer.settings(new Settings().set(Settings.ENABLE_PUSH, 0));
            this.writer.flush();
            this.reader.readConnectionPreface(this);
        }

        private void request(int stream, String path) throws IOException {
            this.writer.headers(true, stream, List.of(new Header(":method", "GET"), new Header(":scheme", this.scheme), new Header(":authority", this.authority), new Header(":path", path)));
            this.writer.flush();
        }

        private void awaitBufferedGoaway() throws IOException {
            for (int count = 0; count < 32; count++) {
                assertTrue(this.source.request(9), "connection closed before the initial GOAWAY");
                if (this.source.getBuffer().getByte(3) == GOAWAY_FRAME) {
                    return;
                }
                assertTrue(this.reader.nextFrame(false, this));
            }
            fail("initial GOAWAY was not received");
        }

        private void awaitTerminalGoaway() throws IOException {
            for (int count = 0; this.lastStreamIds.size() < 2; count++) {
                assertTrue(count < 32, "terminal GOAWAY was not received");
                assertTrue(this.reader.nextFrame(false, this), "connection closed before the terminal GOAWAY");
            }
        }

        private void readToEof() throws IOException {
            for (int count = 0; this.reader.nextFrame(false, this); count++) {
                assertTrue(count < 32, "server did not close after draining both responses");
            }
        }

        private void assertResponse(int stream, String body) {
            Reply reply = this.replies.get(stream);
            assertEquals("200", reply.status);
            assertEquals(body, reply.body.readUtf8());
            assertTrue(reply.ended, "stream " + stream + " did not end before EOF");
        }

        @Override
        public void data(boolean end, int stream, BufferedSource source, int length) throws IOException {
            Reply reply = this.replies.get(stream);
            assertNotNull(reply, "unexpected response stream " + stream);
            reply.body.write(source.readByteArray(length));
            reply.ended |= end;
        }

        @Override
        public void headers(boolean end, int stream, int associated, List<Header> fields) {
            Reply reply = this.replies.get(stream);
            assertNotNull(reply, "unexpected response stream " + stream);
            for (Header field : fields) {
                if (StringUtils.equals(":status", field.name.utf8())) {
                    reply.status = field.value.utf8();
                }
            }
            reply.ended |= end;
        }

        @Override
        public void goAway(int last, ErrorCode code, ByteString debug) {
            assertEquals(ErrorCode.NO_ERROR, code);
            this.lastStreamIds.add(last);
        }

        @Override
        public void settings(boolean clear, Settings settings) {
            try {
                this.writer.applyAndAckSettings(settings);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        @Override
        public void ping(boolean ack, int first, int second) {
            if (!ack) {
                try {
                    this.writer.ping(true, first, second);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        }

        @Override
        public void rstStream(int stream, ErrorCode code) {
            fail("unexpected stream reset: " + stream + ", " + code);
        }

        @Override
        public void pushPromise(int stream, int promised, List<Header> fields) {
            fail("unexpected server push");
        }

        @Override
        public void ackSettings() {
        }

        @Override
        public void windowUpdate(int stream, long increment) {
        }

        @Override
        public void priority(int stream, int dependency, int weight, boolean exclusive) {
        }

        @Override
        public void alternateService(int stream, String origin, ByteString protocol, String host, int port, long age) {
        }
    }

    private static final class Reply {
        private final Buffer  body = new Buffer();
        private       String  status;
        private       boolean ended;
    }
}
