/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.nhttp.server.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "routed={0}, version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpServerOverloadOrderingTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false, "HTTP/1.0" }, { false, "HTTP/1.1" }, { true, "HTTP/1.0" }, { true, "HTTP/1.1" } });
    }

    private final boolean routed;
    private final String  version;

    public HttpServerOverloadOrderingTest(boolean routed, String version) {
        this.routed = routed;
        this.version = version;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void overloadWaitsForEveryAcceptedResponseAndSendsOnlyOneRejection() throws Exception {
        CompletableFuture<AsyncContext> head = new CompletableFuture<>();
        AtomicInteger handled = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(this.routed);
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                int id = handled.getAndIncrement();
                response.setHeader("Connection", "keep-alive");
                response.write("reply-" + id + "\n");
                if (id == 0) {
                    head.complete(request.startAsync());
                }
            }
        });
        try {
            NetListen listener = ServletTestTransport.start(server, false);

            VrtChannel channel = (VrtChannel) server.getNetManager().connectSync(new VrtSocketAddress(1), listener.getInitializer(), VrtSoConfig.asServer());
            ByteArrayOutputStream wire = new ByteArrayOutputStream();
            CountDownLatch closed = new CountDownLatch(1);
            channel.onClose(c -> closed.countDown());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf bytes) {
                    wire.writeBytes(bytes.asByteArray());
                }
            });
            for (int i = 0; i < 204; i++) {
                String request = "GET /" + i + " " + this.version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
                channel.receiveData(ByteBuf.wrap(request.getBytes(StandardCharsets.US_ASCII)));
            }
            AsyncContext first = head.get(5, TimeUnit.SECONDS);
            assertEquals(0, wire.size(), "503 overtook the unfinished first response");
            assertEquals(1, handled.get());
            first.complete();

            assertTrue(closed.await(5, TimeUnit.SECONDS), "overload did not close after its final response");
            assertEquals(200, handled.get());
            String responses = wire.toString(StandardCharsets.US_ASCII);
            int offset = 0;

            for (int i = 0; i < 200; i++) {
                assertTrue(responses.startsWith(this.version + " 200 ", offset), responses.substring(offset));
                int body = responses.indexOf("\r\n\r\n", offset) + 4;
                String expected = "reply-" + i + "\n";
                assertTrue(responses.startsWith(expected, body), responses.substring(body));
                offset = body + expected.length();
            }
            assertTrue(responses.startsWith(this.version + " 503 ", offset), responses.substring(offset));
            int body = responses.indexOf("\r\n\r\n", offset) + 4;
            String expected = "<html><body><h1>503 Service Unavailable</h1></body></html>";
            assertTrue(responses.substring(offset, body).contains("content-length: " + expected.length()));
            assertEquals(expected, responses.substring(body));
        } finally {
            server.stop();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerRejectionWaitsForTheAcceptedResponse() throws Exception {
        verifyRejection("Content-Length: 3\r\n", false, 413, "Payload Too Large");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void expectationRejectionWaitsForTheAcceptedResponse() throws Exception {
        verifyRejection("Content-Length: 1\r\nExpect: unsupported\r\n", false, 417, "Expectation Failed");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transferCodingRejectionWaitsForTheAcceptedResponse() throws Exception {
        boolean http10 = StringUtils.equals(this.version, "HTTP/1.0");
        verifyRejection("Transfer-Encoding: gzip, chunked\r\nExpect: 100-continue\r\n", false, http10 ? 400 : 501, http10 ? "Bad Request" : "Not Implemented");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedBodyRejectionDoesNotDispatchTheRejectedServlet() throws Exception {
        verifyRejection("Content-Length: 2\r\n", true, 503, "Service Unavailable");
    }

    private void verifyRejection(String headers, boolean bodyOverflow, int code, String reason) throws Exception {
        CompletableFuture<AsyncContext> head = new CompletableFuture<>();
        AtomicInteger handled = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(this.routed).maxContentLength(2).bodyQueueCapacity(1).backpressureStrategy(BackpressureStrategy.FAST_FAIL);
        server.addServlet("/*", new HttpServlet() {
            @Override
            public void service(ServletRequest request, ServletResponse response) throws IOException {
                handled.incrementAndGet();
                response.setHeader("Connection", "keep-alive");
                response.write("head");
                head.complete(request.startAsync());
            }
        });
        try {
            NetListen listener = ServletTestTransport.start(server, false);

            VrtChannel channel = (VrtChannel) server.getNetManager().connectSync(new VrtSocketAddress(1), listener.getInitializer(), VrtSoConfig.asServer());
            ByteArrayOutputStream wire = new ByteArrayOutputStream();
            CountDownLatch closed = new CountDownLatch(1);
            channel.onClose(c -> closed.countDown());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf bytes) {
                    wire.writeBytes(bytes.asByteArray());
                }
            });

            channel.receiveData(ByteBuf.wrap(("GET /head " + this.version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.US_ASCII)));
            AsyncContext first = head.get(3, TimeUnit.SECONDS);

            channel.receiveData(ByteBuf.wrap(("POST /rejected " + this.version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + headers + "\r\n").getBytes(StandardCharsets.US_ASCII)));
            if (bodyOverflow) {
                channel.receiveData(ByteBuf.wrap(new byte[] { 'a' }));
                channel.receiveData(ByteBuf.wrap(new byte[] { 'b' }));
            }

            assertEquals(0, wire.size(), "rejection overtook the active HTTP/1 response");
            assertEquals(1, handled.get());
            first.complete();

            assertTrue(closed.await(3, TimeUnit.SECONDS), "rejection did not finish its response");
            assertEquals(1, handled.get(), "rejected request reached the servlet");
            String responses = wire.toString(StandardCharsets.US_ASCII);
            assertTrue(responses.startsWith(this.version + " 200 "), responses);
            int firstBody = responses.indexOf("\r\n\r\n") + 4;
            assertEquals("head", responses.substring(firstBody, firstBody + 4));
            int errorStart = firstBody + 4;
            if (code == 400) {
                // An unpublished malformed start may use the server's compatible HTTP/1.1 fallback.
                assertTrue(responses.startsWith("HTTP/1.0 400 ", errorStart) || responses.startsWith("HTTP/1.1 400 ", errorStart), responses);
            } else {
                assertTrue(responses.startsWith(this.version + " " + code + " ", errorStart), responses);
            }
            int errorBody = responses.indexOf("\r\n\r\n", errorStart) + 4;
            String expected = "<html><body><h1>" + code + " " + reason + "</h1></body></html>";
            assertEquals(expected, responses.substring(errorBody));
            assertTrue(responses.substring(errorStart, errorBody).contains("content-length: " + expected.length()));
            assertFalse(StringUtils.lowerCase(responses.substring(errorStart, errorBody), java.util.Locale.ROOT).contains("transfer-encoding:"));
        } finally {
            server.stop();
        }
    }
}
