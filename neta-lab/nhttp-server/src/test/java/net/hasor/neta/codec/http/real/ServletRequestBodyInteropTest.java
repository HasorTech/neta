/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.bytebuf.SwapFileByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import okhttp3.*;
import okhttp3.EventListener;
import okio.BufferedSink;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, quoteTextArguments = false)
public abstract class ServletRequestBodyInteropTest {
    private static final byte[]            PAYLOAD = new byte[1024 * 1024];
    private static       ServletInteropTls tls;

    private final String  transport;
    private final boolean http2;

    public ServletRequestBodyInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void preparePayloadAndTrust() throws Exception {
        tls = ServletInteropTls.create();
        for (int i = 0; i < PAYLOAD.length; i++) {
            PAYLOAD[i] = (byte) (i * 31 + 7);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void servletReceivesTheEntireRawBodyAcrossABoundedQueue() throws Exception {
        BodyPressureObservation observation = new BodyPressureObservation();
        try (Peer peer = new Peer(null, null, null, server -> server.backpressureStrategy(observation))) {
            RequestBody body = RequestBody.create(PAYLOAD, MediaType.parse("application/octet-stream"));
            assertResponse(peer, "/raw", body, digest(PAYLOAD), observation);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedCodingAndUnsupportedMediaTypeUseDifferent415Fields() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                byte[] body = request.getBody().asByteArray();
                if (request.getHeader("Content-Encoding") != null) {
                    response.setHeader("Accept-Encoding", "identity");
                    response.sendError(415, "Unsupported content coding");
                    return;
                }
                if (!StringUtils.equals(request.getContentType(), "text/plain")) {
                    response.sendError(415, "Unsupported media type");
                    return;
                }
                response.write(new String(body, StandardCharsets.UTF_8));
            }
        }, null)) {
            Request coding = new Request.Builder().url(peer.url("/representation")).header("Content-Encoding", "test-coding").post(RequestBody.create(new byte[] { 1, 2, 3 }, MediaType.parse("text/plain"))).build();
            try (Response response = peer.client.newCall(coding).execute()) {
                assertEquals(peer.protocol, response.protocol());
                assertEquals(415, response.code());
                assertEquals("identity", response.header("Accept-Encoding"));
                assertTrue(response.body().string().contains("Unsupported content coding"));
            }

            Request mediaType = new Request.Builder().url(peer.url("/representation")).post(RequestBody.create("payload".getBytes(StandardCharsets.UTF_8), MediaType.parse("application/octet-stream"))).build();
            try (Response response = peer.client.newCall(mediaType).execute()) {
                assertEquals(peer.protocol, response.protocol());
                assertEquals(415, response.code());
                assertNull(response.header("Accept-Encoding"));
                assertTrue(response.body().string().contains("Unsupported media type"));
            }

            RequestBody supported = RequestBody.create("accepted".getBytes(StandardCharsets.UTF_8), MediaType.parse("text/plain"));
            assertResponse(peer, "/representation", supported, "accepted");
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedRawBodyDeletesOwnedSwapFile() throws Exception {
        verifySwapFileOwnership(false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledRawBodyPreservesActiveOwnerThenDeletesSwapFile() throws Exception {
        verifySwapFileOwnership(false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedMultipartDeletesOwnedSwapFile() throws Exception {
        verifySwapFileOwnership(true, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledMultipartPreservesActiveOwnerThenDeletesSwapFile() throws Exception {
        verifySwapFileOwnership(true, true);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentRawUploadsKeepCancelledOwnersIsolatedAndReuseStorage() throws Exception {
        verifyConcurrentSwapOwnership(false);
    }

    @Test
    @Timeout(value = 45000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentMultipartUploadsKeepCancelledOwnersIsolatedAndReuseStorage() throws Exception {
        verifyConcurrentSwapOwnership(true);
    }

    private void verifyConcurrentSwapOwnership(boolean multipart) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        Map<String, SwapFileByteBuf> bodies = new ConcurrentHashMap<>();
        Map<String, File> files = new ConcurrentHashMap<>();
        Map<String, CountDownLatch> gates = new ConcurrentHashMap<>();
        Map<String, Connection> acquired = new ConcurrentHashMap<>();
        Map<String, String> digests = new ConcurrentHashMap<>();
        List<Call> calls = new ArrayList<>();
        List<Future<IOException>> results = new ArrayList<>();
        ExecutorService callers = Executors.newFixedThreadPool(4);

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                String path = request.getRequestURI();
                try {
                    ByteBuf content = multipart ? request.getFileUpload("file").content() : request.getBody();
                    assertInstanceOf(SwapFileByteBuf.class, content);
                    SwapFileByteBuf body = (SwapFileByteBuf) content;
                    assertTrue(body.isFileMode());
                    files.put(path, body.getTempFile());
                    bodies.put(path, body);
                    CountDownLatch gate = gates.get(path);
                    assertNotNull(gate, "over-limit request reached application body ownership");
                    if (!gate.await(15, TimeUnit.SECONDS)) {
                        throw new IOException("test did not release the active owner");
                    }

                    assertEquals(digests.get(path), digest(body.asByteArray()));
                    response.write(path + ':' + digests.get(path));
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
            }
        }, null, null, server -> server.maxContentLength(PAYLOAD.length + 4096).bodyQueueCapacity(16).backpressureStrategy(BackpressureStrategy.limitedWait(2000)))) {
            OkHttpClient client = peer.client.newBuilder().eventListener(new EventListener() {
                @Override
                public void connectionAcquired(Call call, Connection connection) {
                    acquired.put(call.request().url().encodedPath(), connection);
                }
            }).build();
            try {
                // Establish HTTP/2 before concurrent calls so sibling checks cannot hide reconnects.
                try (Response response = client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals("available", response.body().string());
                }
                Connection initial = acquired.get("/probe");

                for (int i = 0; i < 6; i++) {
                    String path = "/owner-" + i;
                    gates.put(path, new CountDownLatch(1));
                    byte[] payload = PAYLOAD.clone();
                    payload[0] = (byte) i;
                    digests.put(path, digest(payload));
                    RequestBody upload = RequestBody.create(payload, MediaType.get("application/octet-stream"));
                    if (multipart) {
                        upload = new MultipartBody.Builder("concurrent-owner-boundary").setType(MultipartBody.FORM).addFormDataPart("file", "payload.bin", upload).build();
                    }
                    if ((i & 1) != 0) {
                        RequestBody original = upload;
                        upload = new RequestBody() {
                            @Override
                            public MediaType contentType() {
                                return original.contentType();
                            }

                            @Override
                            public void writeTo(BufferedSink sink) throws IOException {
                                original.writeTo(sink);
                            }
                        };
                    }
                    Call call = client.newCall(new Request.Builder().url(peer.url(path)).post(upload).build());
                    calls.add(call);
                    results.add(callers.submit(() -> {
                        try (Response response = call.execute()) {
                            assertEquals(200, response.code());
                            assertEquals(peer.protocol, response.protocol());
                            assertEquals(path + ':' + digests.get(path), response.body().string());
                            return null;
                        } catch (IOException failure) {
                            return failure;
                        }
                    }));

                    if (i != 3) {
                        continue;
                    }

                    awaitOwners(bodies, 4);
                    assertLiveSwapFiles(bodies, files, 0, 4);
                    RequestBody tooLarge = new RequestBody() {
                        @Override
                        public MediaType contentType() {
                            return MediaType.get("application/octet-stream");
                        }

                        @Override
                        public long contentLength() {
                            return PAYLOAD.length + 4097L;
                        }

                        @Override
                        public void writeTo(BufferedSink sink) {
                            fail("rejected Expect request must not send its body");
                        }
                    };
                    try (Response rejected = client.newCall(new Request.Builder().url(peer.url("/over-limit")).header("Expect", "100-continue").post(tooLarge).build()).execute()) {
                        assertEquals(413, rejected.code());
                        assertEquals(peer.protocol, rejected.protocol());
                        rejected.body().bytes();
                    }
                    assertFalse(bodies.containsKey("/over-limit"));

                    // Cancel two uploads while their handlers still hold the spill files.
                    for (int cancelled = 0; cancelled < 2; cancelled++)
                        calls.get(cancelled).cancel();
                    for (int cancelled = 0; cancelled < 2; cancelled++)
                        assertNotNull(results.get(cancelled).get(5, TimeUnit.SECONDS));
                    assertLiveSwapFiles(bodies, files, 0, 4);
                    gates.get("/owner-0").countDown();
                    gates.get("/owner-1").countDown();
                    awaitRetiredOwners(bodies, files, 0, 2);
                    assertLiveSwapFiles(bodies, files, 2, 4);
                }

                awaitOwners(bodies, 6);
                assertLiveSwapFiles(bodies, files, 2, 6);
                for (int i = 2; i < 6; i++)
                    gates.get("/owner-" + i).countDown();
                for (int i = 2; i < 6; i++)
                    assertNull(results.get(i).get(5, TimeUnit.SECONDS));
                awaitRetiredOwners(bodies, files, 0, 6);

                try (Response response = client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals("available", response.body().string());
                }
                if (http2) {
                    for (Connection connection : acquired.values())
                        assertSame(initial, connection);
                }
            } finally {
                gates.values().forEach(CountDownLatch::countDown);
                calls.forEach(Call::cancel);
                callers.shutdownNow();
                assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            gates.values().forEach(CountDownLatch::countDown);
            callers.shutdownNow();
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (originalBytes != metric.totalActiveBytes() || originalAllocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(originalBytes, metric.totalActiveBytes());
        assertEquals(originalAllocations, metric.totalActiveAllocations());
    }

    private static void awaitOwners(Map<String, SwapFileByteBuf> bodies, int count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (bodies.size() != count && System.nanoTime() < deadline)
            Thread.sleep(5);
        assertEquals(count, bodies.size(), "uploads did not reach their independent active owners");
    }

    private static void assertLiveSwapFiles(Map<String, SwapFileByteBuf> bodies, Map<String, File> files, int first, int end) {
        long size = 0;
        HashSet<File> unique = new HashSet<>();

        for (int i = first; i < end; i++) {
            String path = "/owner-" + i;
            assertEquals(1, bodies.get(path).refCnt(), "active owner lost its body");
            assertTrue(files.get(path).isFile());
            assertTrue(unique.add(files.get(path)), "independent requests shared a swap file");
            assertEquals(PAYLOAD.length, files.get(path).length());
            size += files.get(path).length();
        }
        assertEquals((long) (end - first) * PAYLOAD.length, size);
    }

    private static void awaitRetiredOwners(Map<String, SwapFileByteBuf> bodies, Map<String, File> files, int first, int end) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        for (int i = first; i < end; i++) {
            String path = "/owner-" + i;
            while (System.nanoTime() < deadline && (!bodies.get(path).isFree() || files.get(path).exists()))
                Thread.sleep(5);

            assertTrue(bodies.get(path).isFree(), "retired request retained its body: " + path);
            assertFalse(files.get(path).exists(), "retired request retained its file: " + path);
        }
    }

    private void verifySwapFileOwnership(boolean multipart, boolean cancel) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();
        CountDownLatch returnFromHandler = new CountDownLatch(1);

        CountDownLatch returned = new CountDownLatch(1);
        CompletableFuture<SwapFileByteBuf> captured = new CompletableFuture<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                try {
                    ByteBuf body = multipart ? request.getFileUpload("file").content() : request.getBody();
                    assertInstanceOf(SwapFileByteBuf.class, body);
                    captured.complete((SwapFileByteBuf) body);
                    if (!returnFromHandler.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("owner was not released by the test");
                    }

                    response.write(digest(body.asByteArray()));
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                } finally {
                    returned.countDown();
                }
            }
        }, null)) {
            RequestBody content = RequestBody.create(PAYLOAD, MediaType.get("application/octet-stream"));
            if (multipart) {
                content = new MultipartBody.Builder("swap-ownership-boundary").setType(MultipartBody.FORM).addFormDataPart("file", "payload.bin", content).build();
            }
            Call call = peer.client.newCall(new Request.Builder().url(peer.url("/owned")).post(content).build());
            Future<IOException> result = peer.calls.submit(() -> {
                try (Response response = call.execute()) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals(digest(PAYLOAD), response.body().string());
                    return null;
                } catch (IOException failure) {
                    return failure;
                }
            });

            try {
                SwapFileByteBuf body = captured.get(5, TimeUnit.SECONDS);
                assertTrue(body.isFileMode());
                File file = body.getTempFile();
                assertNotNull(file);
                assertEquals(PAYLOAD.length, file.length());
                assertEquals(1, body.refCnt());
                if (cancel) {
                    call.cancel();
                    assertNotNull(result.get(3, TimeUnit.SECONDS));
                    assertProbeConnection(peer);
                    assertEquals(1, body.refCnt(), "cancellation reclaimed an active application's body");
                    assertTrue(file.isFile());
                    assertEquals(digest(PAYLOAD), digest(body.asByteArray()));
                }
                returnFromHandler.countDown();
                if (!cancel) {
                    assertNull(result.get(5, TimeUnit.SECONDS));
                }
                assertTrue(returned.await(3, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (System.nanoTime() < deadline && (!body.isFree() || file.exists()))
                    Thread.sleep(5);

                assertTrue(body.isFree(), "completed request retained its spilled buffer");
                assertFalse(file.exists(), "completed request retained its swap file");
                if (!cancel) {
                    assertProbeConnection(peer);
                }
            } finally {
                returnFromHandler.countDown();
                call.cancel();
            }
        } finally {
            returnFromHandler.countDown();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (bytes != metric.totalActiveBytes() || allocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(bytes, metric.totalActiveBytes());
        assertEquals(allocations, metric.totalActiveAllocations());
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void partiallyReadBodyAccessorsPreserveTheRemainingBytes() throws Exception {
        List<ByteBuf> observed = new CopyOnWriteArrayList<>();
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                boolean multipart = request.isMultipart();
                boolean rawText = StringUtils.equals(request.getRequestURI(), "/remaining-text");
                if (StringUtils.equals(request.getRequestURI(), "/remaining-cached-multipart")) {
                    request.getBody();
                }
                ByteBuf content = multipart ? request.getFileUpload("field").content() : request.getBody();
                observed.add(content);
                content.skipReadableBytes(7);
                int reader = content.readerIndex();
                String value = rawText ? request.getBodyAsString() : request.getParameter("field");
                assertEquals("value", value);
                if (rawText) {
                    assertEquals(value, request.getBodyAsString("US-ASCII"));
                }

                assertEquals(reader, content.readerIndex());
                assertEquals(1, content.refCnt());
                response.write(value);
            }
        }, null, null, 1)) {
            assertResponse(peer, "/remaining-text", RequestBody.create("prefix-value", MediaType.get("text/plain")), "value");
            assertResponse(peer, "/remaining-form", RequestBody.create("prefix-field=value", MediaType.get("application/x-www-form-urlencoded")), "value");

            MultipartBody multipart = new MultipartBody.Builder("remaining-boundary").setType(MultipartBody.FORM).addFormDataPart("field", "prefix-value").build();
            assertResponse(peer, "/remaining-multipart", multipart, "value");
            assertResponse(peer, "/remaining-cached-multipart", multipart, "value");
            assertResponse(peer, "/probe", null, "available");
            assertEquals(5, peer.connections.size());
            for (Connection connection : peer.connections)
                assertSame(peer.connections.get(0), connection);
            if (peer.secure) {
                assertEquals(transport, peer.connections.get(0).handshake().tlsVersion().javaName());
            }
        }
        assertEquals(4, observed.size());
        for (ByteBuf content : observed)
            assertEquals(0, content.refCnt());
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void okhttpMultipartReachesTheServletWithoutTruncation() throws Exception {
        BodyPressureObservation observation = new BodyPressureObservation();
        try (Peer peer = new Peer(null, null, null, server -> server.backpressureStrategy(observation))) {
            RequestBody body = new MultipartBody.Builder().setType(MultipartBody.FORM).addFormDataPart("label", "native okhttp").addFormDataPart("file", "payload.bin", RequestBody.create(PAYLOAD, MediaType.parse("application/octet-stream"))).build();
            assertResponse(peer, "/multipart", body, "native okhttp:" + digest(PAYLOAD), observation);
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyPressureFailureCapturesReaderBeforeFixtureCleanup() throws Exception {
        BodyPressureObservation observation = new BodyPressureObservation();
        AtomicReference<Peer> owner = new AtomicReference<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch returned = new CountDownLatch(1);

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                owner.get().reader.set(Thread.currentThread());
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("reader gate was not released");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                } finally {
                    returned.countDown();
                }
            }
        }, null, null, server -> server.backpressureStrategy(observation))) {
            owner.set(peer);
            RequestBody body = new RequestBody() {
                @Override
                public MediaType contentType() {
                    return MediaType.get("application/octet-stream");
                }

                @Override
                public long contentLength() {
                    return 48 * 1024;
                }

                @Override
                public void writeTo(BufferedSink sink) throws IOException {
                    // Start the reader before filling the queue; headers alone dispatch the servlet.
                    sink.flush();
                    try {
                        if (!entered.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("servlet was not dispatched");
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IOException(failure);
                    }
                    sink.write(PAYLOAD, 0, 48 * 1024);
                }
            };

            try {
                AssertionError failure = assertThrows(AssertionError.class, () -> assertResponse(peer, "/held-reader", body, "unused", observation));
                String report = failure.getMessage();
                assertTrue(report.contains("actualStatus=503"), report);
                assertTrue(report.contains("queueFullCalls="), report);
                assertTrue(report.contains("reader="), report);
                assertTrue(report.contains("CountDownLatch.await"), report);
                assertTrue(observation.fullCalls.get() > 0, report);
                assertEquals(1, returned.getCount(), "diagnostics must precede reader cleanup");
            } finally {
                release.countDown();
                assertTrue(returned.await(5, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyMultipartNamesSurviveStreamedAndCachedAccess() throws Exception {
        verifyMultipartMetadata(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartPartHeadersAreLocaleIndependent() throws Exception {
        verifyMultipartMetadata(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartFilenameBeforeNamePreservesBothParameters() throws Exception {
        verifyDisposition("form-data; filename=\"upload.txt\"; name=\"field\"", "field", "upload.txt");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartExtensionParameterDoesNotSupplyTheName() throws Exception {
        verifyDisposition("form-data; x-name=\"decoy\"; name=\"field\"", "field", null);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartQuotedExtensionValueDoesNotSupplyTheName() throws Exception {
        verifyDisposition("form-data; note=\"name=decoy\"; name=\"field\"", "field", null);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartQuotedPairsPreserveTheFieldName() throws Exception {
        verifyDisposition("form-data; name=\"field\\\"\\\\id\"", "field\"\\id", null);
    }

    private void verifyDisposition(String disposition, String name, String filename) throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    if (cached) {
                        request.getBody();
                    }
                    List<FileUpload> parts = request.getFileUploads();
                    StringBuilder result = new StringBuilder().append(parts.size());

                    for (FileUpload part : parts) {
                        result.append(':').append(part.name()).append(':').append(part.filename()).append(':').append(new String(part.content().asByteArray(), StandardCharsets.US_ASCII));
                    }
                    response.write(result.toString());
                }
            }, null, null, 1)) {
                MultipartBody body = new MultipartBody.Builder("disposition-boundary").setType(MultipartBody.FORM).addPart(Headers.of("Content-Disposition", disposition), RequestBody.create("value", null)).build();
                assertResponse(peer, "/disposition", body, name == null ? "0" : "1:" + name + ":" + filename + ":value");
                assertResponse(peer, "/probe", null, "available");
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartParameterWhitespaceAndCasePreserveValues() throws Exception {
        verifyDisposition("form-data ; NAME \t= \t{field} ; FILENAME = upload.txt", "{field}", "upload.txt");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartQuotedSeparatorsAndFilenameEscapesRemainData() throws Exception {
        verifyDisposition("form-data; name=\"field;id\"; filename=\"file\\\"\\\\name;id.txt\"", "field;id", "file\"\\name;id.txt");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedMultipartMetadataIsSkippedWithoutCorruptingTheNextRequest() throws Exception {
        verifyDisposition("form-data; name=\"field\"; note=\"unterminated", null, null);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void utf8MultipartNamesAndFilesSurviveStreamedAndCachedAccess() throws Exception {
        String field = "caf\u00e9-\u5b57\u6bb5-e\u0301-\uD83D\uDE80";
        String filename = "r\u00e9sum\u00e9-\u6587\u4ef6-\uD83D\uDE80.bin";
        String value = "v\u00e4lue-\u5185\u5bb9";
        byte[] binary = { 0, 13, 10, (byte) 0xff, (byte) 0xc3, 40 };

        for (boolean cached : new boolean[] { false, true }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    if (cached) {
                        request.getBody();
                    }
                    List<FileUpload> parts = request.getFileUploads();
                    StringBuilder result = new StringBuilder().append(parts.size()).append(':').append(request.getParameter(field));

                    for (FileUpload part : parts) {
                        result.append(':').append(part.name()).append(':').append(part.filename()).append(':').append(digest(part.content().asByteArray()));
                    }
                    response.setContentType("text/plain; charset=UTF-8");
                    response.write(result.toString());
                }
            }, null, null, 1)) {
                MultipartBody body = new MultipartBody.Builder("utf8-boundary").setType(MultipartBody.FORM).addFormDataPart(field, value).addFormDataPart(field, filename, RequestBody.create(binary, MediaType.get("application/octet-stream"))).addFormDataPart(field, "second-" + filename, RequestBody.create(binary, MediaType.get("application/octet-stream"))).build();
                String expected = "3:" + value + ":" + field + ":null:" + digest(value.getBytes(StandardCharsets.UTF_8)) + ":" + field + ":" + filename + ":" + digest(binary) + ":" + field + ":second-" + filename + ":" + digest(binary);
                assertResponse(peer, "/utf8-metadata", body, expected);
                assertResponse(peer, "/probe", null, "available");
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartExplicitCharsetControlsTextValues() throws Exception {
        verifyMultipartTextCharset("text/plain; charset=\"ISO-8859-1\"", null, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartDefaultCharsetControlsFollowingTextValues() throws Exception {
        verifyMultipartTextCharset("text/plain", "ISO-8859-1", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartLateDefaultCharsetControlsEarlierTextValues() throws Exception {
        verifyMultipartTextCharset("text/plain", "ISO-8859-1", true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartPartCharsetOverridesTheFormDefault() throws Exception {
        verifyMultipartTextCharset("text/plain; charset=ISO-8859-1", "UTF-8", false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartCharsetNamesDoNotComeFromQuotedExtensions() throws Exception {
        verifyMultipartTextCharset("text/plain; x-charset=UTF-8; note=\"charset=UTF-8\"; charset=\"ISO-8859-1\"", null, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartDefaultCharsetLabelUsesItsOwnEncoding() throws Exception {
        verifyMultipartTextCharset("text/plain", "ISO-8859-1", true, StandardCharsets.UTF_16LE);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartMimeCommentAfterMediaTypeKeepsTheCharset() throws Exception {
        verifyMultipartLiteralType("text/plain (comment); charset=ISO-8859-1", null, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartMimeCommentBeforeCharsetKeepsTheValue() throws Exception {
        verifyMultipartLiteralType("text/plain; charset=(outer (nested) escaped\\)end)ISO-8859-1", null, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartMimeCommentAfterCharsetKeepsTheValue() throws Exception {
        verifyMultipartLiteralType("text/plain; charset=ISO-8859-1 (comment)", null, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartMimeCommentedPlainTextUsesTheFormDefault() throws Exception {
        verifyMultipartLiteralType("(leading) text (type) / plain (tail)", "ISO-8859-1", 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartMimeMalformedCommentsFailAndRelease() throws Exception {
        verifyMultipartLiteralType("text/plain; charset=ISO-8859-1 (unclosed", null, 400);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartFoldedCharsetRetainsItsMeaning() throws Exception {
        verifyMultipartLiteralType("text/plain;\r\n\tcharset=ISO-8859-1", null, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartFoldedCommentRetainsItsMeaning() throws Exception {
        verifyMultipartLiteralType("text/plain (first\r\n second);\r\n charset=ISO-8859-1", null, 200);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartFoldedDispositionAndColonRemainOneField() throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            List<ByteBuf> retained = new CopyOnWriteArrayList<>();
            try {
                try (Peer peer = new Peer(new HttpServlet() {
                    @Override
                    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                        if (cached) {
                            request.getBody();
                        }
                        List<FileUpload> parts = request.getFileUploads();
                        assertEquals(1, parts.size());
                        FileUpload part = parts.get(0);
                        retained.add(part.content().retain());

                        assertEquals("field", part.name());
                        assertEquals("file \tname.txt", part.filename());
                        assertEquals("text/plain", part.contentType());
                        assertEquals("first\tContent-Type: application/json", part.header("X-Note"));
                        response.write(part.content().getString(0, part.content().readableBytes(), StandardCharsets.US_ASCII));
                    }
                }, null, null, 1)) {
                    String wire = "--fold\r\nContent-Disposition: form-data;\r\n\tname=\"field\";\r\n filename=\"file \r\n\tname.txt\"\r\n" + "Content-Type: text/plain\r\nX-Note: first\r\n\tContent-Type: application/json\r\n\r\nvalue\r\n--fold--\r\n";
                    assertResponse(peer, "/fold", RequestBody.create(wire, MediaType.get("multipart/form-data; boundary=fold")), "value");
                    assertProbeConnection(peer);
                }
                assertEquals(1, retained.size());
                assertEquals(1, retained.get(0).refCnt());
                assertArrayEquals("value".getBytes(StandardCharsets.US_ASCII), retained.get(0).asByteArray());
            } finally {
                retained.forEach(ByteBuf::release);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartFoldedOrphanRejectsWithoutPoisoningTheConnection() throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    if (cached) {
                        request.getBody();
                    }
                    request.getFileUploads();
                    response.write("unexpected publication");
                }
            }, null, null, 1)) {
                String wire = "--fold\r\nContent-Disposition: form-data; name=\"first\"\r\n\r\nvalue\r\n" + "--fold\r\n Content-Disposition: form-data; name=\"second\"\r\n\r\nvalue\r\n--fold--\r\n";
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/fold")).post(RequestBody.create(wire, MediaType.get("multipart/form-data; boundary=fold"))).build()).execute()) {
                    assertEquals(400, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    if (peer.secure) {
                        assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                    }
                    assertNotNull(response.body().string());
                }

                assertProbeConnection(peer);
            }
        }
    }

    private void verifyMultipartLiteralType(String type, String defaultCharset, int expectedStatus) throws Exception {
        byte[] expected = "caf\u00e9".getBytes(StandardCharsets.ISO_8859_1);
        for (boolean cached : new boolean[] { false, true }) {
            List<ByteBuf> retained = new CopyOnWriteArrayList<>();
            try {
                try (Peer peer = new Peer(new HttpServlet() {
                    @Override
                    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                        if (cached) {
                            request.getBody();
                        }
                        FileUpload part = request.getFileUpload("field");
                        retained.add(part.content().retain());
                        assertEquals(type.replace("\r\n", ""), part.contentType());
                        response.setContentType("text/plain; charset=UTF-8");
                        response.write(request.getParameter("field"));
                    }
                }, null, null, 3)) {
                    String data = "--mime-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\nContent-Type: " + type + "\r\n\r\ncaf\u00e9\r\n";
                    if (defaultCharset != null) {
                        data += "--mime-boundary\r\nContent-Disposition: form-data; name=\"_charset_\"\r\n\r\n" + defaultCharset + "\r\n";
                    }
                    data += "--mime-boundary--\r\n";
                    RequestBody body = RequestBody.create(data.getBytes(StandardCharsets.ISO_8859_1), MediaType.get("multipart/form-data; boundary=mime-boundary"));
                    try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/mime-charset")).post(body).build()).execute()) {
                        String result = response.body().string();
                        assertEquals(expectedStatus, response.code(), result);
                        assertEquals(peer.protocol, response.protocol());
                        if (peer.secure) {
                            assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                        }
                        if (expectedStatus == 200) {
                            assertEquals("caf\u00e9", result);
                        }
                    }

                    assertProbeConnection(peer);
                }
                assertEquals(1, retained.size());
                assertEquals(1, retained.get(0).refCnt());
                assertArrayEquals(expected, retained.get(0).asByteArray());
            } finally {
                retained.forEach(ByteBuf::release);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartHeaderBudgetCountsWireBytesAndPreservesRecovery() throws Exception {
        String head = "Content-Disposition: form-data; name=\"field\"\r\nX-Note: caf\u00e9\r\n continued\r\n\r\n";
        String part = "--budget\r\n" + head + "value\r\n";
        String longer = "--budget\r\n" + head.replace("caf", "xcaf") + "value\r\n";
        verifyMultipartBudget(new MultipartLimits(head.getBytes(StandardCharsets.UTF_8).length, 2), new String[] { part + "--budget--\r\n", longer + "--budget--\r\n", part.repeat(2) + "--budget--\r\n" }, new int[] { 1, -1, 2 });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartPartBudgetIncludesDiscardedPartsAndPreservesRecovery() throws Exception {
        String part = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n";
        String ignored = "--budget\r\nX-Ignored: yes\r\n\r\nvalue\r\n";
        verifyMultipartBudget(new MultipartLimits(256, 2), new String[] { part.repeat(2) + "--budget--\r\n", part.repeat(3) + "--budget--\r\n", ignored.repeat(2) + part + "--budget--\r\n" }, new int[] { 2, -1, -1 });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartBudgetsCanBeRaisedBeyondTheirDefaults() throws Exception {
        String part = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n";
        String large = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\nX-Long: " + "x".repeat(8192) + "\r\n\r\nvalue\r\n--budget--\r\n";
        verifyMultipartBudget(new MultipartLimits(16384, 129), new String[] { large, part.repeat(129) + "--budget--\r\n" }, new int[] { 1, 129 });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartDefaultBudgetsRejectExcessMetadata() throws Exception {
        String part = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n";
        String large = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\nX-Long: " + "x".repeat(8192) + "\r\n\r\nvalue\r\n--budget--\r\n";
        verifyMultipartBudget(MultipartLimits.DEFAULT, new String[] { large, part.repeat(129) + "--budget--\r\n" }, new int[] { -1, -1 });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartLongPreambleDoesNotConsumeTheHeaderBudget() throws Exception {
        String wire = "p".repeat(128 * 1024) + "\r\n--budget\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--budget--\r\nepilogue";
        verifyMultipartBudget(new MultipartLimits(64, 1), new String[] { wire }, new int[] { 1 });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartEmptyHeadersDoNotConsumePayloadAsMetadata() throws Exception {
        String ignored = "--budget\r\n\r\nContent-Disposition: form-data; name=\"forged\"\r\n\r\nvalue\r\n";
        String valid = "--budget\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n";
        verifyMultipartBudget(new MultipartLimits(2, 1), new String[] { "--budget\r\n\r\n" + "x".repeat(128) + "\r\n--budget--\r\n", ignored + "--budget--\r\n" }, new int[] { 0, 0 });
        verifyMultipartBudget(new MultipartLimits(64, 2), new String[] { ignored + valid + "--budget--\r\n", ignored.repeat(2) + valid + "--budget--\r\n" }, new int[] { 1, -1 });
    }

    private void verifyMultipartBudget(MultipartLimits limits, String[] wires, int[] counts) throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            List<ByteBuf> retainedParts = new CopyOnWriteArrayList<>();
            List<ByteBuf> retainedBodies = new CopyOnWriteArrayList<>();

            try {
                try (Peer peer = new Peer(new HttpServlet() {
                    @Override
                    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                        if (cached) {
                            retainedBodies.add(request.getBody().retain());
                        }
                        List<FileUpload> parts;
                        try {
                            parts = request.getFileUploads();
                        } catch (HttpProtocolException failure) {
                            assertEquals(413, failure.statusCode());
                            assertSame(failure, assertThrows(HttpProtocolException.class, request::getFileUploads));
                            assertSame(failure, assertThrows(HttpProtocolException.class, request::getBody));
                            throw failure;
                        }
                        for (FileUpload part : parts) {
                            retainedParts.add(part.content().retain());
                            assertEquals("field", part.name());
                            assertEquals("value", part.content().getString(0, 5, StandardCharsets.US_ASCII));
                        }
                        response.write(Integer.toString(parts.size()));
                    }
                }, null, null, server -> server.maxChunkSize(1024).multipartLimits(limits))) {
                    for (int i = 0; i < wires.length; i++) {
                        RequestBody body = RequestBody.create(wires[i].getBytes(StandardCharsets.UTF_8), MediaType.get("multipart/form-data; boundary=budget"));
                        try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/budget")).post(body).build()).execute()) {
                            String result = response.body().string();
                            assertEquals(counts[i] < 0 ? 413 : 200, response.code(), result);
                            assertEquals(peer.protocol, response.protocol());
                            if (peer.secure) {
                                assertEquals(this.transport, response.handshake().tlsVersion().javaName());
                            }
                            if (counts[i] >= 0) {
                                assertEquals(Integer.toString(counts[i]), result);
                            }
                        }
                        assertResponse(peer, "/probe", null, "available");
                        if (this.http2) {
                            assertEquals((i + 1) * 2, peer.connections.size());
                            for (Connection connection : peer.connections)
                                assertSame(peer.connections.get(0), connection);
                        }
                    }
                }
                int expected = 0;
                for (int count : counts)
                    if (count > 0) {
                        expected += count;
                    }
                assertEquals(expected, retainedParts.size());
                for (ByteBuf part : retainedParts) {
                    assertEquals(1, part.refCnt());
                    assertArrayEquals("value".getBytes(StandardCharsets.US_ASCII), part.asByteArray());
                }
                assertEquals(cached ? wires.length : 0, retainedBodies.size());

                for (int i = 0; i < retainedBodies.size(); i++) {
                    assertEquals(1, retainedBodies.get(i).refCnt());
                    assertArrayEquals(wires[i].getBytes(StandardCharsets.UTF_8), retainedBodies.get(i).asByteArray());
                }
            } finally {
                retainedParts.forEach(ByteBuf::release);
                retainedBodies.forEach(ByteBuf::release);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartInvalidCharsetsFailWithoutPoisoningTheNextRequest() throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            for (String type : new String[] { "text/plain; charset=unknown-neta-charset", "text/plain; charset=UTF-8; charset=ISO-8859-1", "text/plain; charset=\"UTF-8" }) {
                List<ByteBuf> retained = new CopyOnWriteArrayList<>();
                try {
                    try (Peer peer = new Peer(new HttpServlet() {
                        @Override
                        protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                            if (cached) {
                                request.getBody();
                            }
                            retained.add(request.getFileUpload("field").content().retain());
                            response.write(request.getParameter("field"));
                        }
                    }, null, null, 1)) {
                        String data = "--charset-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n" + "Content-Type: " + type + "\r\n\r\nvalue\r\n--charset-boundary--\r\n";
                        try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/invalid-charset")).post(RequestBody.create(data, MediaType.get("multipart/form-data; boundary=charset-boundary"))).build()).execute()) {
                            assertEquals(400, response.code());
                            assertEquals(peer.protocol, response.protocol());
                            assertNotNull(response.body().string());
                        }

                        assertProbeConnection(peer);
                    }
                    assertEquals(1, retained.size());
                    assertEquals(1, retained.get(0).refCnt());
                    assertArrayEquals("value".getBytes(StandardCharsets.US_ASCII), retained.get(0).asByteArray());
                } finally {
                    retained.forEach(ByteBuf::release);
                }
            }
        }
    }

    private void verifyMultipartTextCharset(String type, String defaultCharset, boolean lateDefault) throws Exception {
        verifyMultipartTextCharset(type, defaultCharset, lateDefault, null);
    }

    private void verifyMultipartTextCharset(String type, String defaultCharset, boolean lateDefault, Charset labelEncoding) throws Exception {
        byte[] latin = "caf\u00e9".getBytes(StandardCharsets.ISO_8859_1);
        byte[] utf8 = "\u5185\u5bb9".getBytes(StandardCharsets.UTF_8);

        for (boolean cached : new boolean[] { false, true }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    if (cached) {
                        request.getBody();
                    }
                    response.setContentType("text/plain; charset=UTF-8");
                    response.write(request.getParameterValues("field") + ":" + request.getParameter("_charset_") + ":" + digest(request.getFileUpload("field").content().asByteArray()));
                }
            }, null, null, 1)) {
                MultipartBody.Builder builder = new MultipartBody.Builder("charset-boundary").setType(MultipartBody.FORM);
                if (defaultCharset != null && !lateDefault) {
                    addDefaultCharset(builder, defaultCharset, labelEncoding);
                }
                builder.addPart(Headers.of("Content-Disposition", "form-data; name=\"field\""), RequestBody.create(latin, MediaType.get(type)));
                builder.addPart(Headers.of("Content-Disposition", "form-data; name=\"field\""), RequestBody.create(utf8, MediaType.get("text/plain; charset=UTF-8")));
                if (defaultCharset != null && lateDefault) {
                    addDefaultCharset(builder, defaultCharset, labelEncoding);
                }

                assertResponse(peer, "/text-charset", builder.build(), "[caf\u00e9, \u5185\u5bb9]:" + defaultCharset + ":" + digest(latin));
                assertResponse(peer, "/probe", null, "available");
            }
        }
    }

    private static void addDefaultCharset(MultipartBody.Builder builder, String value, Charset encoding) {
        if (encoding == null) {
            builder.addFormDataPart("_charset_", value);
        } else {
            builder.addPart(Headers.of("Content-Disposition", "form-data; name=\"_charset_\""), RequestBody.create(value.getBytes(encoding), MediaType.get("text/plain; charset=" + encoding.name())));
        }
    }

    private void verifyMultipartMetadata(boolean empty) throws Exception {
        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            for (boolean cached : new boolean[] { false, true }) {
                try (Peer peer = new Peer(new HttpServlet() {
                    @Override
                    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                        if (cached) {
                            request.getBody();
                        }
                        List<FileUpload> parts = request.getFileUploads();
                        FileUpload part = parts.get(0);
                        response.write(parts.size() + ":" + part.name() + ":" + request.getParameter(part.name()) + ":" + part.header("CONTENT-DISPOSITION") + ":" + part.header("content-id") + ":" + part.header("CONTENT-ID"));
                    }
                }, null, null, 3)) {
                    for (String name : empty ? new String[] { "", " \t " } : new String[] { "field" }) {
                        MultipartBody body = new MultipartBody.Builder("test-boundary").setType(MultipartBody.FORM).addPart(new Headers.Builder().add("Content-Disposition", "form-data; name=\"" + name + "\"").add("Content-ID", "identifier").build(), RequestBody.create("value", null)).build();
                        assertResponse(peer, "/metadata", body, "1:" + name + ":value:form-data; name=\"" + name + "\":identifier:identifier");
                    }
                }
            }
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledRawReadCannotBecomeAPartialSuccessfulBody() throws Exception {
        cancelPartialBody("/raw", MediaType.parse("application/octet-stream"), new byte[4096]);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mediaTypeLookalikesDoNotPublishFormFieldsOrConsumeRawBodies() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.isMultipart() + ":" + request.getParameter("field") + ":" + request.getParameter("query") + ":" + request.getFileUploads().size() + ":" + request.getBodyAsString());
            }
        }, null)) {
            for (String type : new String[] { "application/x-www-form-urlencoded-extra", "x-application/x-www-form-urlencoded", "text/plain; note=\"application/x-www-form-urlencoded\"", "multipart/form-data-extra; boundary=test-boundary", "text/plain; note=\"multipart/form-data\"; boundary=test-boundary" }) {
                assertResponse(peer, "/types?query=one", RequestBody.create("field=value", MediaType.get(type)), "false:null:one:0:field=value");
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mediaTypeCaseAndParametersPreserveRealFormParsing() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.isMultipart() + ":" + request.getParameter("field") + ":" + request.getParameter("query") + ":" + request.getParameterMap().size());
            }
        }, null)) {
            for (String type : new String[] { "application/x-www-form-urlencoded", "APPLICATION/X-WWW-FORM-URLENCODED; charset=UTF-8", "Application/X-Www-Form-Urlencoded; note=\"multipart/form-data\"" }) {
                assertResponse(peer, "/types?query=one", RequestBody.create("field=value", MediaType.get(type)), "false:value:one:2");
            }
            String multipart = "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--test-boundary--\r\n";
            assertResponse(peer, "/types?query=one", RequestBody.create(multipart, MediaType.get("MULTIPART/FORM-DATA; boundary=test-boundary")), "true:value:one:2");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aMultipartClosingBoundaryCannotHideACancelledHttpBody() throws Exception {
        byte[] body = ("--test-boundary\r\nContent-Disposition: form-data; name=\"label\"\r\n\r\n" + "complete MIME but incomplete HTTP\r\n--test-boundary--\r\n").getBytes(StandardCharsets.US_ASCII);
        cancelPartialBody("/multipart", MediaType.parse("multipart/form-data; boundary=test-boundary"), body);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartBoundaryQuotesAndQuotedPairsPreserveTheNativeBody() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.write(request.getParameter("field"));
            }
        }, null)) {
            String[] types = { "multipart/form-data; note=\"x; boundary=wrong\"; boundary=test-boundary", "multipart/form-data; note=\"x\\\"; boundary=wrong\"; boundary=test-boundary", "multipart/form-data; boundary=\"test\\-boundary\"" };
            for (String type : types) {
                String data = "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--test-boundary--\r\n";
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/quoted")).header("Content-Type", type).post(RequestBody.create(data, null)).build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals("value", response.body().string());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void missingAndAmbiguousMultipartBoundariesFailWithoutPoisoningTheNextRequest() throws Exception {
        for (String type : new String[] { "multipart/form-data", "multipart/form-data; note=\"x; boundary=test-boundary\"", "multipart/form-data; boundary=test-boundary; boundary=other" }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("parts:" + request.getFileUploads().size());
                }
            }, null)) {
                String data = "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--test-boundary--\r\n";
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/invalid-boundary")).header("Content-Type", type).post(RequestBody.create(data, null)).build()).execute()) {
                    assertEquals(400, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertNotNull(response.body().string());
                }
                assertProbeConnection(peer);
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void multipartTransportPaddingPreservesStreamedAndCachedParts() throws Exception {
        for (boolean cached : new boolean[] { false, true }) {
            try (Peer peer = new Peer(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    if (cached) {
                        request.getBody();
                    }
                    response.write(request.getFileUploads().size() + ":" + request.getParameter("first") + ":" + request.getParameter("second"));
                }
            }, null, null, 3)) {
                String data = "preamble\r\n--test-boundary \t\r\nContent-Disposition: form-data; name=\"first\"\r\n\r\none\r\n--test-boundar-x\r\n\r\n" + "--test-boundary\t \r\nContent-Disposition: form-data; name=\"second\"\r\n\r\ntwo\r\n" + "--test-boundary-- \t";
                for (String ending : new String[] { "", "\r\nepilogue" }) {
                    assertResponse(peer, "/padding", RequestBody.create(data + ending, MediaType.get("multipart/form-data; boundary=test-boundary")), "2:one\r\n--test-boundar-x\r\n:two");
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedMultipartFramingFailsWithoutPoisoningTheNextRequest() throws Exception {
        String first = "--test-boundary\r\nContent-Disposition: form-data; name=\"first\"\r\n\r\none";
        for (boolean cached : new boolean[] { false, true }) {
            for (String data : new String[] { "", "no boundary", first + "\r\n--test-boundary--junk\r\n", first + "\r\n--test-boundary\r\nContent-Disposition: form-data; name=\"second\"\r\n\r\nunfinished" }) {
                try (Peer peer = new Peer(new HttpServlet() {
                    @Override
                    protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                        response.write("available");
                    }

                    @Override
                    protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                        if (cached) {
                            request.getBody();
                        }
                        response.write("parts:" + request.getFileUploads().size());
                    }
                }, null, null, 3)) {
                    try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/bad-framing")).post(RequestBody.create(data, MediaType.get("multipart/form-data; boundary=test-boundary"))).build()).execute()) {
                        assertEquals(400, response.code());
                        assertEquals(peer.protocol, response.protocol());
                        assertNotNull(response.body().string());
                    }
                    assertProbeConnection(peer);
                }
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownDrainsSynchronousRequestsWithOwnedWorkers() throws Exception {
        verifyGracefulShutdown(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownDrainsSynchronousRequestsWithBorrowedWorkers() throws Exception {
        verifyGracefulShutdown(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownDrainsAsyncRequestsWithOwnedWorkers() throws Exception {
        verifyGracefulShutdown(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownDrainsAsyncRequestsWithBorrowedWorkers() throws Exception {
        verifyGracefulShutdown(true, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncRedispatchExecutorRejectionCompletesWithError() throws Exception {
        verifyAsyncRedispatch(true, false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aDuplicateAsyncDispatchDoesNotCancelTheFirstDispatch() throws Exception {
        AtomicBoolean refused = new AtomicBoolean();
        AtomicInteger dispatched = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    dispatched.incrementAndGet();
                    response.write("accepted:" + request.getBodyAsString());
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.dispatch("/accepted");
                try {
                    context.dispatch("/duplicate");
                } catch (IllegalStateException expected) {
                    refused.set(true);
                }
            }
        }, null)) {
            assertResponse(peer, "/duplicate", RequestBody.create("payload", MediaType.parse("text/plain")), "accepted:payload");
            assertTrue(refused.get());
            assertEquals(1, dispatched.get());
            assertProbeConnection(peer);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncReentryReusesItsContextAndRenewsCycleListeners() throws Exception {
        AtomicReference<AsyncContext> first = new AtomicReference<>();
        AtomicBoolean same = new AtomicBoolean(true);
        AtomicInteger visits = new AtomicInteger();
        AtomicInteger restarted = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        CountDownLatch completion = new CountDownLatch(1);
        AsyncListener listener = new AsyncListener() {
            @Override
            public void onStartAsync(AsyncContext context) {
                restarted.incrementAndGet();
                context.addListener(this);
            }

            @Override
            public void onComplete(AsyncContext context) {
                completed.incrementAndGet();
                completion.countDown();
            }
        };

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                int visit = visits.incrementAndGet();
                if (visit == 4) {
                    response.write("cycles:" + request.getBodyAsString());
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                if (visit == 1) {
                    first.set(context);
                    context.addListener(listener);
                } else {
                    same.set(same.get() && first.get() == context);
                }
                context.dispatch("/cycle-" + visit);
            }
        }, null)) {
            try {
                assertResponse(peer, "/cycles", RequestBody.create("payload", MediaType.parse("text/plain")), "cycles:payload");
                assertTrue(same.get(), "each cycle created another timeout owner");
                assertTrue(completion.await(2, TimeUnit.SECONDS));
                assertEquals(2, restarted.get());
                assertEquals(1, completed.get());
                assertTrue(first.get().isCompleted());

                assertProbeConnection(peer);
            } finally {
                if (first.get() != null) {
                    first.get().complete();
                }
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anOldAsyncTimeoutCannotCompleteTheNewCycle() throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        CompletableFuture<AsyncContext> restarted = new CompletableFuture<>();
        AtomicInteger staleTimeouts = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                AsyncContext context = request.startAsync();
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    context.setTimeout(0);
                    restarted.complete(context);
                } else {
                    context.setTimeout(20);
                    context.addListener(new AsyncListener() {
                        @Override
                        public void onTimeout(AsyncContext ignored) {
                            staleTimeouts.incrementAndGet();
                        }
                    });
                    context.dispatch("/new-cycle");
                }
            }
        }, null, workers)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/old-cycle")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            AsyncContext context = restarted.get(3, TimeUnit.SECONDS);

            try {
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                assertThrows(TimeoutException.class, () -> received.get(1500, TimeUnit.MILLISECONDS), "a disabled new-cycle timeout must survive the watchdog tick");
                assertEquals(0, staleTimeouts.get());

                context.getResponse().write("new:" + context.getRequest().getBodyAsString());
                context.complete();
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals("new:payload", response.body().string());
                }
                assertProbeConnection(peer);
            } finally {
                context.complete();
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncCompletionWaitsForTheInitialCallbackToReturn() throws Exception {
        CountDownLatch requested = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean active = new AtomicBoolean();
        AtomicBoolean premature = new AtomicBoolean();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                active.set(true);
                try {
                    AsyncContext context = request.startAsync();
                    context.addListener(new AsyncListener() {
                        @Override
                        public void onComplete(AsyncContext ignored) {
                            premature.set(active.get());
                        }
                    });
                    response.write("completed:" + request.getBodyAsString());
                    context.complete();
                    requested.countDown();
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("test did not release the initial callback");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                } finally {
                    active.set(false);
                }
            }
        }, null)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/complete")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            try {
                assertTrue(requested.await(3, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> received.get(100, TimeUnit.MILLISECONDS));
                assertFalse(premature.get());

                release.countDown();
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals("completed:payload", response.body().string());
                }

                assertFalse(premature.get());
                assertProbeConnection(peer);
            } finally {
                release.countDown();
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncRedispatchWaitsUntilTheInitialServletReturns() throws Exception {
        CountDownLatch submitted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch redispatched = new CountDownLatch(1);
        AtomicBoolean initialActive = new AtomicBoolean();
        AtomicBoolean concurrent = new AtomicBoolean();
        CompletableFuture<AsyncContext> owner = new CompletableFuture<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    concurrent.set(initialActive.get());
                    redispatched.countDown();
                    response.write("redispatched:" + request.getBodyAsString());
                    return;
                }

                initialActive.set(true);
                try {
                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    owner.complete(context);
                    context.dispatch("/redispatched");
                    submitted.countDown();
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("test did not release the initial callback");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                } finally {
                    initialActive.set(false);
                }
            }
        }, null)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/initial")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            try {
                assertTrue(submitted.await(3, TimeUnit.SECONDS));
                assertFalse(redispatched.await(100, TimeUnit.MILLISECONDS), "redispatch started while the original callback still owned the request");
                assertFalse(received.isDone());

                release.countDown();
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(200, response.code());
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals("redispatched:payload", response.body().string());
                }

                assertFalse(concurrent.get());
                assertTrue(owner.get(3, TimeUnit.SECONDS).isCompleted());
                assertProbeConnection(peer);
            } finally {
                release.countDown();
                if (owner.isDone()) {
                    owner.get().complete();
                }
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncRedispatchSuccessCompletesItsOriginalContext() throws Exception {
        verifyAsyncRedispatch(false, false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureCompletesAndReleasesItsBody() throws Exception {
        verifyInitialAsyncFailure(false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureAllowsListenerRecovery() throws Exception {
        verifyInitialAsyncFailure(true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureSurvivesAThrowingListener() throws Exception {
        verifyInitialAsyncFailure(false, true);
    }

    private void verifyInitialAsyncFailure(boolean recover, boolean listenerThrows) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicReference<ByteBuf> retainedBody = new AtomicReference<>();
        AtomicReference<Throwable> notified = new AtomicReference<>();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger trailingListeners = new AtomicInteger();
        AtomicInteger errorResponses = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("initial async callback failed");

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                retainedBody.set(request.getBody().retain());
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        notified.set(cause);
                        if (listenerThrows) {
                            throw new IllegalStateException("error listener failed");
                        }

                        if (recover) {
                            try {
                                owner.getResponse().setStatus(202);
                                owner.getResponse().write("listener:payload");
                                owner.complete();
                            } catch (IOException failed) {
                                throw new IllegalStateException(failed);
                            }
                        }
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        trailingListeners.incrementAndGet();
                    }
                });
                if (!recover) {
                    response.write("uncommitted success");
                }
                started.complete(context);
                throw failure;
            }
        }, (status, message, cause, request, response) -> {
            errorResponses.incrementAndGet();
            response.setStatus(status);
            response.write("fallback");
        }, workers)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/failure")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals(recover ? 202 : 500, response.code());
                    String body = response.body().string();
                    assertEquals(recover ? "listener:payload" : "fallback", body);
                    assertEquals(body.getBytes(StandardCharsets.UTF_8).length, response.body().contentLength());
                }
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);

                assertSame(failure, notified.get());
                assertEquals(1, trailingListeners.get());
                assertTrue(context.isCompleted(), "failed async request was left alive");
                assertEquals(1, completions.get());
                assertEquals(recover ? 0 : 1, errorResponses.get());
                assertEquals(1, retainedBody.get().refCnt(), "only the test's retained body reference may remain");

                assertProbeConnection(peer);
                context.complete();
                assertEquals(1, completions.get());
            } finally {
                context.complete();
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            ByteBuf body = retainedBody.get();
            if (body != null) {
                body.release();
            }
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailuresDoNotExhaustAdmission() throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        List<AsyncContext> contexts = new CopyOnWriteArrayList<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                contexts.add(context);
                throw new IllegalStateException("initial async callback failed");
            }
        }, (status, message, cause, request, response) -> {
            response.setStatus(status);
            response.write("fallback");
        }, workers)) {
            try {
                // Cross the server's unchanged 200-request admission limit without holding work.
                for (int i = 0; i < 201; i++) {
                    try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/failure")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute()) {
                        assertEquals(500, response.code(), "request " + i);
                        assertEquals(peer.protocol, response.protocol());
                        assertEquals("fallback", response.body().string());
                    }
                    workers.submit(() -> {
                    }).get(3, TimeUnit.SECONDS);
                }

                assertEquals(201, contexts.size());
                assertTrue(contexts.stream().allMatch(AsyncContext::isCompleted), "failed contexts remained registered");
                assertResponse(peer, "/probe", null, "available");
                if (this.http2) {
                    assertEquals(202, peer.connections.size());
                    for (Connection connection : peer.connections) {
                        assertSame(peer.connections.get(0), connection);
                    }
                }
            } finally {
                contexts.forEach(AsyncContext::complete);
            }
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutRedispatchKeepsOwnershipUntilListenersReturn() throws Exception {
        verifyTimeoutHandoff(true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutCompletionKeepsOwnershipUntilListenersReturn() throws Exception {
        verifyTimeoutHandoff(false);
    }

    private void verifyTimeoutHandoff(boolean redispatch) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<AsyncContext> restarted = new CompletableFuture<>();
        CountDownLatch notification = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger remainingListeners = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    context.setTimeout(0);
                    restarted.complete(context);
                    return;
                }

                response.write("timeout:" + request.getBodyAsString());
                context.setTimeout(1);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext expired) {
                        if (redispatch) {
                            expired.dispatch("/recovered");
                        } else {
                            expired.complete();
                        }
                        notification.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("test did not release its timeout listener");
                            }
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(failure);
                        }
                    }

                    @Override
                    public void onComplete(AsyncContext ignored) {
                        completions.incrementAndGet();
                    }
                });
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext ignored) {
                        remainingListeners.incrementAndGet();
                    }
                });
                started.complete(context);
            }
        }, null, workers)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/timeout")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                assertTrue(notification.await(3, TimeUnit.SECONDS));
                Future<?> following = workers.submit(() -> {
                });
                assertThrows(TimeoutException.class, () -> following.get(100, TimeUnit.MILLISECONDS), "the active timeout listener must retain its request worker");
                assertFalse(restarted.isDone(), "timeout notification overlapped the new cycle");
                assertEquals(0, completions.get());
                assertThrows(TimeoutException.class, () -> received.get(100, TimeUnit.MILLISECONDS));

                release.countDown();
                following.get(3, TimeUnit.SECONDS);
                if (redispatch) {
                    assertSame(context, restarted.get(3, TimeUnit.SECONDS));
                    workers.submit(() -> {
                    }).get(3, TimeUnit.SECONDS);
                    assertFalse(context.isCompleted());
                    context.complete();
                }

                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals(200, response.code());
                    assertEquals("timeout:payload", response.body().string());
                }

                assertEquals(1, remainingListeners.get());
                assertTrue(context.isCompleted());
                assertProbeConnection(peer);
            } finally {
                release.countDown();
                context.complete();
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            release.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncRedispatchFailureNotifiesAndCompletesItsOriginalContext() throws Exception {
        verifyAsyncRedispatch(false, true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncRejectionListenerCanCompleteItsOwnResponse() throws Exception {
        verifyAsyncRedispatch(true, false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncDispatchFailureListenerCanCompleteItsOwnResponse() throws Exception {
        verifyAsyncRedispatch(false, true, true);
    }

    private void verifyAsyncRedispatch(boolean reject, boolean fail, boolean recover) throws Exception {
        ExecutorService workers = Executors.newSingleThreadExecutor();
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<Void> completed = new CompletableFuture<>();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger dispatches = new AtomicInteger();
        AtomicReference<Throwable> error = new AtomicReference<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    dispatches.incrementAndGet();
                    if (fail) {
                        throw new IllegalStateException("injected async dispatch failure");
                    }

                    response.write("redispatched:" + request.getBodyAsString());
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext context, Throwable cause) {
                        error.set(cause);
                        if (recover) {
                            try {
                                context.getResponse().setStatus(202);
                                context.getResponse().write("listener-recovered");
                                context.complete();
                            } catch (IOException failure) {
                                throw new IllegalStateException(failure);
                            }
                        }
                    }

                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        completed.complete(null);
                    }
                });
                started.complete(context);
            }
        }, null, workers)) {
            Future<Response> received = peer.calls.submit(() -> peer.client.newCall(new Request.Builder().url(peer.url("/async")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                if (reject) {
                    workers.shutdown();
                    assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
                }
                context.dispatch("/redispatched");
                try (Response response = received.get(2, TimeUnit.SECONDS)) {
                    assertEquals(peer.protocol, response.protocol());
                    assertEquals(recover ? 202 : reject || fail ? 500 : 200, response.code());
                    String body = response.body().string();
                    assertEquals(body.getBytes(StandardCharsets.UTF_8).length, response.body().contentLength());
                    if (recover) {
                        assertEquals("listener-recovered", body);
                    } else if (!reject && !fail) {
                        assertEquals("redispatched:payload", body);
                    } else {
                        assertTrue(body.contains("500"));
                    }
                }
                completed.get(2, TimeUnit.SECONDS);

                assertEquals(1, completions.get());
                assertEquals(reject ? 0 : 1, dispatches.get());
                assertTrue(context.isCompleted(), "terminal redispatch must retire the original context");
                if (reject) {
                    assertInstanceOf(RejectedExecutionException.class, error.get());
                } else if (fail) {
                    assertInstanceOf(IllegalStateException.class, error.get());
                } else {
                    assertNull(error.get());
                }

                context.complete();
                assertEquals(1, completions.get());
                if (!reject) {
                    assertProbeConnection(peer);
                }
            } finally {
                context.complete();
                if (received.isDone() && !received.isCancelled()) {
                    try (Response ignored = received.get()) {
                    }
                }
            }
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interruptedShutdownCannotDispatchQueuedWorkIntoADestroyedServlet() throws Exception {
        ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        ExecutorService stopper = Executors.newSingleThreadExecutor();
        CountDownLatch occupied = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch stoppingStarted = new CountDownLatch(1);
        AtomicReference<Thread> stopping = new AtomicReference<>();
        AtomicInteger handled = new AtomicInteger();
        AtomicBoolean destroyed = new AtomicBoolean();
        Future<Boolean> blocker = workers.submit(() -> {
            occupied.countDown();
            return release.await(10, TimeUnit.SECONDS);
        });

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                handled.incrementAndGet();
            }

            @Override
            public void destroy() {
                destroyed.set(true);
            }
        }, null, workers)) {
            assertTrue(occupied.await(3, TimeUnit.SECONDS));
            peer.server.addListener(new ServerListener() {
                @Override
                public void onServerStopping(NetaHttpServer server) {
                    stoppingStarted.countDown();
                }
            });

            Future<IOException> response = peer.calls.submit(() -> {
                try (Response received = peer.client.newCall(new Request.Builder().url(peer.url("/queued")).post(RequestBody.create(new byte[] { 1, 2, 3 }, MediaType.parse("application/octet-stream"))).build()).execute()) {
                    received.body().string();
                    return null;
                } catch (IOException failure) {
                    return failure;
                }
            });

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

            while (workers.getQueue().isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(1, workers.getQueue().size(), "the request must be admitted before stopping");
            Future<?> stopped = stopper.submit(() -> {
                stopping.set(Thread.currentThread());
                peer.server.stop();
            });
            assertTrue(stoppingStarted.await(3, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> stopped.get(150, TimeUnit.MILLISECONDS), "server never waited for the queued request");
            assertFalse(destroyed.get(), "Servlet was destroyed while the admitted request was waiting");

            stopping.get().interrupt();
            stopped.get(5, TimeUnit.SECONDS);
            assertTrue(destroyed.get());
            IOException failure = response.get(3, TimeUnit.SECONDS);
            assertNotNull(failure, "an unhandled request must not acquire a successful response");
            assertFalse(failure instanceof InterruptedIOException, "shutdown must terminate the connection, not await peer timeout");
            release.countDown();

            assertTrue(blocker.get(3, TimeUnit.SECONDS));
            assertEquals("usable", workers.submit(() -> "usable").get(3, TimeUnit.SECONDS));
            assertEquals(0, handled.get(), "queued work entered the application after Servlet.destroy");
        } finally {
            release.countDown();
            workers.shutdownNow();
            stopper.shutdownNow();

            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(stopper.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private void verifyGracefulShutdown(boolean borrowed, boolean asynchronous) throws Exception {
        ExecutorService workers = borrowed ? Executors.newSingleThreadExecutor() : null;
        ExecutorService async = Executors.newSingleThreadExecutor();
        ExecutorService stopper = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch stopping = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicBoolean destroyedWhileActive = new AtomicBoolean();
        CompletableFuture<Throwable> application = new CompletableFuture<>();
        byte[] payload = new byte[4096];

        HttpServlet servlet = new HttpServlet() {
            private void consume(ServletRequest request, ServletResponse response, AsyncContext context) {
                active.incrementAndGet();
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("shutdown test did not release its request");
                    }

                    response.write(digest(request.getBody().asByteArray()));
                    application.complete(null);
                } catch (Throwable failure) {
                    application.complete(failure);
                } finally {
                    active.decrementAndGet();
                    if (context != null) {
                        context.complete();
                    }
                }
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                if (asynchronous) {
                    AsyncContext context = request.startAsync();
                    async.execute(() -> consume(request, response, context));
                } else {
                    consume(request, response, null);
                }
            }

            @Override
            public void destroy() {
                destroyedWhileActive.set(active.get() != 0);
            }
        };

        try (Peer peer = new Peer(servlet, null, workers)) {
            peer.server.addListener(new ServerListener() {
                @Override
                public void onServerStopping(NetaHttpServer server) {
                    stopping.countDown();
                }
            });
            Future<String> response = peer.calls.submit(() -> {
                Request request = new Request.Builder().url(peer.url("/shutdown")).post(RequestBody.create(payload, MediaType.parse("application/octet-stream"))).build();
                try (Response received = peer.client.newCall(request).execute()) {
                    assertEquals(200, received.code());
                    assertEquals(peer.protocol, received.protocol());
                    return received.body().string();
                }
            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));

            Future<?> stopped = stopper.submit(peer.server::stop);
            assertTrue(stopping.await(3, TimeUnit.SECONDS));
            try {
                assertThrows(TimeoutException.class, () -> stopped.get(150, TimeUnit.MILLISECONDS), "server destroyed an accepted request before its grace period");
            } finally {
                release.countDown();
            }
            assertEquals(digest(payload), response.get(5, TimeUnit.SECONDS));
            stopped.get(5, TimeUnit.SECONDS);

            assertNull(application.get(3, TimeUnit.SECONDS));
            assertFalse(destroyedWhileActive.get(), "Servlet.destroy raced an active service callback");
            if (workers != null) {
                assertFalse(workers.isShutdown());
                assertEquals("usable", workers.submit(() -> "usable").get(3, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
            async.shutdownNow();
            stopper.shutdownNow();
            if (workers != null) {
                workers.shutdownNow();
                assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            }

            assertTrue(async.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(stopper.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedMultipartUsesItsClientErrorStatus() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                request.getFileUploads();
            }
        }, null)) {
            try (Response response = peer.client.newCall(malformedRequest(peer)).execute()) {
                assertEquals(400, response.code());
                assertEquals(peer.protocol, response.protocol());

                String body = response.body().string();
                assertTrue(body.contains("400 Bad Request"));
                assertEquals(body.getBytes(StandardCharsets.UTF_8).length, response.body().contentLength());
            }
            assertProbeConnection(peer);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorHandlerReplacesBufferedSuccessDataAndLength() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.setContentLength(1);
                response.setHeader("X-Stale", "must-be-discarded");
                response.write("stale-success");
                throw new IllegalStateException("application failure after buffered output");
            }
        }, (code, message, cause, request, response) -> {
            response.setStatus(code);
            response.setHeader("X-Error", "custom-handler");
            response.write("handled-" + code);
        })) {
            try (Response response = peer.client.newCall(malformedRequest(peer)).execute()) {
                assertEquals(500, response.code());
                assertEquals(peer.protocol, response.protocol());
                assertNull(response.header("X-Stale"));
                assertEquals("custom-handler", response.header("X-Error"));
                assertEquals(11, response.body().contentLength());
                assertEquals("handled-500", response.body().string());
            }
            assertProbeConnection(peer);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendErrorReplacesAnEarlierContentLength() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.setContentLength(1);
                response.write("discarded");
                response.sendError(400, "bad input");
            }
        }, null)) {
            try (Response response = peer.client.newCall(malformedRequest(peer)).execute()) {
                assertEquals(400, response.code());

                String body = "<html><body><h1>400 bad input</h1></body></html>";
                assertEquals(body.length(), response.body().contentLength());
                assertEquals(body, response.body().string());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamingErrorHandlerCompletesItsResponse() throws Exception {
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                throw new IllegalStateException("invoke the streaming error handler");
            }
        }, (code, message, cause, request, response) -> {
            response.setStatus(code);
            response.write("handled-");
            response.flushBuffer();
            response.write(Integer.toString(code));
        })) {
            OkHttpClient bounded = peer.client.newBuilder().readTimeout(2, TimeUnit.SECONDS).build();
            try (Response response = bounded.newCall(malformedRequest(peer)).execute()) {
                assertEquals(500, response.code());
                assertEquals(peer.protocol, response.protocol());
                assertEquals("handled-500", response.body().string());
            }
            assertProbeConnection(peer);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyFailureAfterVisibleStreamingHeadersTerminatesOnlyItsResponse() throws Exception {
        CountDownLatch failAfterPrefix = new CountDownLatch(1);
        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.write("prefix");
                response.flushBuffer();
                try {
                    if (!failAfterPrefix.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("peer did not consume the streaming prefix");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                request.getFileUploads();
            }
        }, null)) {
            OkHttpClient bounded = peer.client.newBuilder().readTimeout(2, TimeUnit.SECONDS).build();
            try (Response response = bounded.newCall(malformedRequest(peer)).execute()) {
                assertEquals(200, response.code());
                assertEquals("prefix", response.body().source().readUtf8(6));
                failAfterPrefix.countDown();
                IOException failure = assertThrows(IOException.class, () -> response.body().string());
                assertFalse(failure instanceof InterruptedIOException, "server left the response open until the peer timed out: " + failure);
            }
            // OkHttp retires pooled connections after a server-initiated reset. The native
            // HTTP/2 engine verifies same-connection recovery in ServletHttp2ErrorInteropTest.
            assertResponse(peer, "/probe", null, "available");
        } finally {
            failAfterPrefix.countDown();
        }
    }

    private static Request malformedRequest(Peer peer) {
        String body = "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nmissing terminator";
        return new Request.Builder().url(peer.url("/invalid")).post(RequestBody.create(body, MediaType.parse("multipart/form-data; boundary=test-boundary"))).build();
    }

    private void assertProbeConnection(Peer peer) throws Exception {
        assertResponse(peer, "/probe", null, "available");
        if (this.http2) {
            assertEquals(2, peer.connections.size());
            assertSame(peer.connections.get(0), peer.connections.get(1));
        }
    }

    private void cancelPartialBody(String path, MediaType type, byte[] prefix) throws Exception {
        CountDownLatch releaseWriter = new CountDownLatch(1);
        CountDownLatch prefixWritten = new CountDownLatch(1);

        try (Peer peer = new Peer()) {
            RequestBody body = new RequestBody() {
                @Override
                public MediaType contentType() {
                    return type;
                }

                @Override
                public long contentLength() {
                    return prefix.length + 4096;
                }

                @Override
                public void writeTo(BufferedSink sink) throws IOException {
                    sink.write(prefix);
                    sink.flush();
                    prefixWritten.countDown();
                    try {
                        if (!releaseWriter.await(10, TimeUnit.SECONDS)) {
                            throw new IOException("test upload was not released");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                }
            };

            Call call = peer.client.newCall(new Request.Builder().url(peer.url(path)).post(body).build());
            Future<IOException> failure = peer.calls.submit(() -> {
                try (Response response = call.execute()) {
                    response.body().string();
                    return null;
                } catch (IOException e) {
                    return e;
                }
            });

            try {
                assertTrue(prefixWritten.await(5, TimeUnit.SECONDS));
                awaitBodyRead(peer.reader);
                assertFalse(peer.outcome.isDone(), "HTTP content has not ended");
                call.cancel();
                releaseWriter.countDown();
                Throwable observed = peer.outcome.get(3, TimeUnit.SECONDS);
                assertInstanceOf(HttpProtocolException.class, observed, "cancelled body was published as successful: " + observed);
                assertEquals(400, ((HttpProtocolException) observed).status().code());
                assertNotNull(failure.get(3, TimeUnit.SECONDS));
                assertResponse(peer, "/probe", null, "available");
                if (this.http2) {
                    assertEquals(2, peer.connections.size());
                    assertSame(peer.connections.get(0), peer.connections.get(1), "a cancelled body must not close unrelated streams");
                }
            } finally {
                call.cancel();
                releaseWriter.countDown();
            }
        } finally {
            releaseWriter.countDown();
        }
    }

    private static void assertResponse(Peer peer, String path, RequestBody body, String expected) throws Exception {
        assertResponse(peer, path, body, expected, null);
    }

    private static void assertResponse(Peer peer, String path, RequestBody body, String expected, BodyPressureObservation observation) throws Exception {
        Request.Builder request = new Request.Builder().url(peer.url(path));
        if (body != null) {
            request.post(body);
        }

        long started = System.nanoTime();
        long wallStarted = System.currentTimeMillis();

        try (Response response = peer.client.newCall(request.build()).execute()) {
            if (response.code() != 200 && observation != null) {
                fail(observation.describe(peer, path, response.code(), started, wallStarted));
            }
            assertEquals(200, response.code());
            assertEquals(peer.protocol, response.protocol());
            assertEquals(expected, response.body().string());
        }
    }

    private static final class BodyPressureObservation implements BackpressureStrategy {
        private final    AtomicInteger        fullCalls = new AtomicInteger();
        private final    BackpressureStrategy delegate  = BackpressureStrategy.limitedWait(100);
        private volatile NetChannel           channel;
        private volatile long                 lastFullNanos;
        private volatile long                 producerId;
        private volatile int                  lastChunkBytes;

        @Override
        public Decision onQueueFull(NetChannel channel, HttpContent content) {
            this.channel = channel;
            this.lastChunkBytes = content.content().readableBytes();
            this.producerId = Thread.currentThread().getId();
            this.lastFullNanos = System.nanoTime();
            this.fullCalls.incrementAndGet();
            return this.delegate.onQueueFull(channel, content);
        }

        private String describe(Peer peer, String path, int status, long started, long wallStarted) {
            long now = System.nanoTime();
            StringBuilder result = new StringBuilder("body pressure observation path=").append(path).append(" protocol=").append(peer.protocol).append(" actualStatus=").append(status).append(" elapsedMonotonicMs=").append(TimeUnit.NANOSECONDS.toMillis(now - started)).append(" elapsedWallMs=").append(System.currentTimeMillis() - wallStarted).append(" bodyQueueCapacity=2 waitMillis=100 queueFullCalls=").append(this.fullCalls.get()).append(" lastChunkBytes=").append(this.lastChunkBytes).append(" lastFullAgeMs=")
                    .append(this.lastFullNanos == 0 ? -1 : TimeUnit.NANOSECONDS.toMillis(now - this.lastFullNanos));

            NetChannel observed = this.channel;
            if (observed != null) {
                result.append(" channel=").append(observed.getChannelId()).append(" closed=").append(observed.isClose()).append(" readBackpressured=").append(observed.isReadBackpressured()).append(" receivedBytes=").append(observed.getRcvBytes());
            }
            Thread reader = peer.reader.get();
            result.append("\nreader=").append(reader == null ? "not entered" : threadSnapshot(reader.getId()));
            if (this.producerId != 0) {
                result.append("\nlastProducer=").append(threadSnapshot(this.producerId));
            }
            return result.toString();
        }

        private static String threadSnapshot(long id) {
            ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(new long[] { id }, true, true)[0];
            if (info == null) {
                return "thread no longer live: " + id;
            }

            StringBuilder result = new StringBuilder(info.toString());
            for (StackTraceElement frame : info.getStackTrace())
                result.append("\n    at ").append(frame);

            return result.toString();
        }
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer               server      = new NetaHttpServer().http2(true).bodyQueueCapacity(2).maxChunkSize(16 * 1024).backpressureStrategy(BackpressureStrategy.limitedWait(100));
        private final ExecutorService              calls       = Executors.newSingleThreadExecutor();
        private final AtomicReference<Thread>      reader      = new AtomicReference<>();
        private final CompletableFuture<Throwable> outcome     = new CompletableFuture<>();
        private final List<Connection>             connections = new CopyOnWriteArrayList<>();
        private final boolean                      secure      = !StringUtils.equals(transport, "TCP");
        private final Protocol                     protocol    = http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
        private final OkHttpClient                 client;
        private final NetListen                    listener;

        private Peer() throws Exception {
            this(null, null);
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler) throws Exception {
            this(servlet, errorHandler, null);
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler, ExecutorService executor) throws Exception {
            this(servlet, errorHandler, executor, null);
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler, ExecutorService executor, int chunkSize) throws Exception {
            this(servlet, errorHandler, executor, server -> server.maxChunkSize(chunkSize));
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler, ExecutorService executor, Consumer<NetaHttpServer> configure) throws Exception {
            if (configure != null) {
                configure.accept(this.server);
            }
            if (executor != null) {
                this.server.executor(executor);
            }

            this.server.addServlet("/*", servlet != null ? servlet : new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("available");
                }

                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    reader.set(Thread.currentThread());
                    try {
                        String answer;
                        if (StringUtils.equals(request.getRequestURI(), "/multipart")) {
                            String label = request.getParameter("label");
                            ByteBuf file = request.getFileUpload("file").content();
                            answer = label + ":" + digest(file.asByteArray());
                        } else {
                            answer = digest(request.getBody().asByteArray());
                        }
                        response.write(answer);
                        outcome.complete(null);
                    } catch (RuntimeException | IOException e) {
                        outcome.complete(e);
                        throw e;
                    }
                }
            });

            this.server.addServlet("/probe", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("available");
                }
            });

            if (errorHandler != null) {
                this.server.errorHandler(errorHandler);
            }

            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(10, TimeUnit.SECONDS).callTimeout(15, TimeUnit.SECONDS).eventListener(new EventListener() {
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
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(http2 ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(this.protocol));
            }
            this.client = builder.build();
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
            } catch (Throwable e) {
                close();
                throw e;
            }
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path;
        }

        @Override
        public void close() throws Exception {
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();

            this.server.stop();
            this.calls.shutdownNow();
            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static String digest(byte[] data) {
        try {
            return data.length + ":" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static void awaitBodyRead(AtomicReference<Thread> reader) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            Thread thread = reader.get();
            if (thread != null && thread.getState() == Thread.State.TIMED_WAITING) {
                for (StackTraceElement frame : thread.getStackTrace()) {
                    if (StringUtils.equals(frame.getClassName(), "net.hasor.nhttp.server.internal.BodyChannelInputStream")) {
                        return;
                    }
                }
            }
            Thread.sleep(1);
        }
        fail("servlet did not wait for the rest of the HTTP body");
    }
}
