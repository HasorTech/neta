/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpRequestEncoder;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.http.client.HttpClientConfig;
import net.hasor.neta.http.client.NetaHttpClient;
import net.hasor.nhttp.client.HttpClient;
import net.hasor.nhttp.client.HttpVersionPolicy;
import net.hasor.nhttp.request.ContentBody;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.api.server.ServerSessionListener;
import org.eclipse.jetty.http2.frames.DataFrame;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.eclipse.jetty.http2.server.RawHTTP2ServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.Callback;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class NhttpRequestExpectationInteropTest {
    private static final String CONTINUE  = "100-CoNtInUe";
    private static final String EXTENSION = "extension=\"one,100-continue,two\"";
    private static final String REJECTION = "100-continue requires request content";
    private static final String BODY      = "abc";
    private static final int    TIMEOUT   = 5_000;

    @ParameterizedTest
    @ValueSource(strings = { "HTTP/1.0", "HTTP/1.1", "HTTP/2.0" })
    void preparationRejectsARealContinueTokenAndReleasesTheOwnedEmptyBuffer(String version) throws Exception {
        ByteBuf empty = ByteBufAllocator.DEFAULT.buffer(1, 1);
        Request invalid = new Request.Builder().url("http://localhost/upload").put(ContentBody.byteBuf(empty)).addHeader(HttpHeaderNames.EXPECT, EXTENSION).addHeader(HttpHeaderNames.EXPECT, CONTINUE).build();

        HttpObjectWriter writer = new HttpObjectWriter();
        HttpVersion protocol = HttpVersion.valueOf(version);
        IOException rejected = assertThrows(IOException.class, () -> release(writer.write(invalid, protocol)));
        assertEquals(REJECTION, rejected.getMessage());
        assertEquals(0, empty.refCnt());

        Request quotedExtension = new Request.Builder().url("http://localhost/upload").put(ContentBody.empty()).header(HttpHeaderNames.EXPECT, EXTENSION).build();
        release(writer.write(quotedExtension, protocol));
        release(writer.write(request(80, BODY), protocol));
    }

    @Test
    void http10WriterRejectsBeforeEncodingAndAllowsContent() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        NetManager manager = new NetManager();
        try (ServerSocket listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(TIMEOUT);
            int port = listener.getLocalPort();
            var rejectedBytes = executor.submit(() -> readAllRequestBytes(listener));
            NetChannel rejectedChannel = connectHttp10(manager, port);
            try {
                assertRejected(() -> sendHttp10(rejectedChannel, request(port, "")));
            } finally {
                rejectedChannel.close().get(TIMEOUT, TimeUnit.MILLISECONDS);
            }
            assertArrayEquals(new byte[0], rejectedBytes.get(TIMEOUT, TimeUnit.MILLISECONDS));

            var received = executor.submit(() -> acceptHttp1Request(listener, false));
            NetChannel channel = connectHttp10(manager, port);
            try {
                sendHttp10(channel, request(port, BODY));
                received.get(TIMEOUT, TimeUnit.MILLISECONDS);
            } finally {
                channel.close().get(TIMEOUT, TimeUnit.MILLISECONDS);
            }
        } finally {
            manager.shutdown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void http11ClientDoesNotSendAnEmptyExpectedUpload(Client client) throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        try (ServerSocket listener = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(TIMEOUT);
            var rejectedBytes = executor.submit(() -> readAllRequestBytes(listener));
            int port = listener.getLocalPort();
            assertAll(() -> assertRejected(() -> execute(client, false, request(port, ""))), () -> assertArrayEquals(new byte[0], rejectedBytes.get(TIMEOUT, TimeUnit.MILLISECONDS)));

            var received = executor.submit(() -> acceptHttp1Request(listener, true));
            assertEquals(204, execute(client, false, request(port, BODY)));
            received.get(TIMEOUT, TimeUnit.MILLISECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(Client.class)
    void http2ClientDoesNotSendAnEmptyExpectedUpload(Client client) throws Exception {
        Server server = new Server();
        AtomicInteger requests = new AtomicInteger();
        ArrayBlockingQueue<String> bodies = new ArrayBlockingQueue<>(1);
        RawHTTP2ServerConnectionFactory factory = new RawHTTP2ServerConnectionFactory(new HttpConfiguration(), new ServerSessionListener.Adapter() {
            @Override
            public Stream.Listener onNewStream(Stream stream, HeadersFrame headers) {
                requests.incrementAndGet();
                MetaData.Request request = (MetaData.Request) headers.getMetaData();
                assertEquals("PUT", request.getMethod());
                assertEquals("/upload", request.getURI().getPath());
                assertEquals(CONTINUE, request.getFields().get(HttpHeaderNames.EXPECT));
                return new Stream.Listener.Adapter() {
                    private final ByteArrayOutputStream body = new ByteArrayOutputStream();

                    @Override
                    public void onData(Stream current, DataFrame frame, Callback callback) {
                        byte[] content = new byte[frame.getData().remaining()];
                        frame.getData().get(content);
                        this.body.writeBytes(content);
                        callback.succeeded();
                        if (frame.isEndStream()) {
                            assertTrue(bodies.offer(this.body.toString(StandardCharsets.US_ASCII)));
                            MetaData response = new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 204, new HttpFields());
                            current.headers(new HeadersFrame(current.getId(), response, null, true), Callback.NOOP);
                        }
                    }
                };
            }
        });
        ServerConnector connector = new ServerConnector(server, factory);
        connector.setHost("127.0.0.1");
        server.addConnector(connector);
        try {
            server.start();
            int port = connector.getLocalPort();
            assertAll(() -> assertRejected(() -> execute(client, true, request(port, ""))), () -> assertEquals(0, requests.get()));

            assertEquals(204, execute(client, true, request(port, BODY)));
            assertEquals(BODY, bodies.poll(TIMEOUT, TimeUnit.MILLISECONDS));
            assertEquals(1, requests.get());
        } finally {
            server.stop();
            server.join();
        }
    }

    private static void assertRejected(Executable send) {
        IOException rejected = assertThrows(IOException.class, send);
        assertEquals(REJECTION, rejected.getMessage());
    }

    private static NetChannel connectHttp10(NetManager manager, int port) throws Exception {
        return manager.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> ctx.addLastEncoder("http", new HttpRequestEncoder()), TcpProvider.newConfig());
    }

    private static void sendHttp10(NetChannel channel, Request request) throws Exception {
        HttpObject[] objects = new HttpObjectWriter().write(request, HttpVersion.HTTP_1_0);
        channel.sendData(objects).get(TIMEOUT, TimeUnit.MILLISECONDS);
    }

    private static byte[] readAllRequestBytes(ServerSocket listener) throws IOException {
        try (Socket peer = listener.accept()) {
            peer.setSoTimeout(TIMEOUT);
            return peer.getInputStream().readAllBytes();
        }
    }

    private static boolean acceptHttp1Request(ServerSocket listener, boolean http11) throws IOException {
        try (Socket peer = listener.accept()) {
            peer.setSoTimeout(TIMEOUT);
            InputStream input = peer.getInputStream();
            assertEquals("PUT /upload HTTP/1." + (http11 ? "1" : "0"), readLine(input));
            List<String> observed = readFields(input);
            assertTrue(observed.stream().anyMatch(line -> StringUtils.equalsIgnoreCase("expect: " + CONTINUE, line)));
            if (http11) {
                assertTrue(observed.stream().anyMatch(line -> StringUtils.equalsIgnoreCase("transfer-encoding: chunked", line)));
                assertEquals("3", readLine(input));
                assertEquals(BODY, readLine(input));
                assertEquals("0", readLine(input));
                assertEquals("", readLine(input));
                peer.getOutputStream().write(ascii("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"));
            } else {
                assertTrue(observed.stream().anyMatch(line -> StringUtils.equalsIgnoreCase("content-length: 3", line)));
                assertArrayEquals(ascii(BODY), input.readNBytes(BODY.length()));
            }
            return true;
        }
    }

    private static Request request(int port, String body) {
        return new Request.Builder().url("http://127.0.0.1:" + port + "/upload").put(ContentBody.stream(() -> new ByteArrayInputStream(ascii(body)))).header(HttpHeaderNames.EXPECT, CONTINUE).build();
    }

    private static int execute(Client client, boolean http2, Request request) throws Exception {
        try {
            if (client == Client.CURRENT_SYNC || client == Client.CURRENT_ASYNC) {
                var policy = http2 ? HttpVersionPolicy.HTTP_2 : HttpVersionPolicy.HTTP_1_1;
                try (HttpClient current = HttpClient.newBuilder().versionPolicy(policy).callTimeout(TIMEOUT).build()) {
                    var call = current.newCall(request);
                    return (client == Client.CURRENT_SYNC ? call.execute() : call.executeAsync().get(TIMEOUT, TimeUnit.MILLISECONDS)).statusCode();
                }
            }

            var policy = http2 ? net.hasor.neta.http.client.HttpVersionPolicy.HTTP_2 : net.hasor.neta.http.client.HttpVersionPolicy.HTTP_1_1;
            try (NetaHttpClient legacy = new NetaHttpClient(new HttpClientConfig().versionPolicy(policy).timeoutMillis(TIMEOUT))) {
                return (client == Client.LEGACY_SYNC ? legacy.execute(request) : legacy.executeAsync(request).get(TIMEOUT, TimeUnit.MILLISECONDS)).statusCode();
            }
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException cause) {
                throw cause;
            }
            throw failure;
        }
    }

    private static List<String> readFields(InputStream input) throws IOException {
        List<String> fields = new ArrayList<>();
        String line;
        while (StringUtils.isNotEmpty(line = readLine(input))) {
            fields.add(line);
        }
        return fields;
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        for (int i = 0; i < 2048; i++) {
            int value = input.read();
            if (value == -1) {
                throw new IOException("premature end of request");
            }
            if (value == '\r') {
                assertEquals('\n', input.read());
                return line.toString(StandardCharsets.US_ASCII);
            }
            line.write(value);
        }
        throw new IOException("request line exceeds fixture limit");
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }

    private static void release(HttpObject[] objects) {
        for (HttpObject object : objects) {
            object.release();
        }
    }

    private enum Client {
        CURRENT_SYNC,
        CURRENT_ASYNC,
        LEGACY_SYNC,
        LEGACY_ASYNC
    }
}
