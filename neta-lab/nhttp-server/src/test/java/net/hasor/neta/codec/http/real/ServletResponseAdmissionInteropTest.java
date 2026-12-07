/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import com.sun.management.ThreadMXBean;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.ErrorCode;
import okhttp3.internal.http2.Header;
import okhttp3.internal.http2.Http2Connection;
import okhttp3.internal.http2.Http2Stream;
import okio.BufferedSource;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("transports")
public class ServletResponseAdmissionInteropTest {
    private static final int               RESPONSE_LIMIT            = 4097;
    private static final int               REQUEST_LIMIT             = 200;
    private static final int               WRITE_ALLOCATION_OVERHEAD = 128;
    private static       ServletInteropTls tls;
    private final        String            transport;

    public static Collection<Object[]> transports() {
        return List.of(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public ServletResponseAdmissionInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentBufferedResponsesRespectAdmissionAndReuseCancelledSlots() throws Exception {
        verifyRetainedAdmission(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentRequestFieldsRetireWithTheirOwnersAndPreserveSurvivors() throws Exception {
        verifyRetainedAdmission(true);
    }

    private void verifyRetainedAdmission(boolean fields) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        byte[] payload = new byte[RESPONSE_LIMIT];

        for (int i = 0; i < payload.length; i++)
            payload[i] = (byte) (i % 251);
        Map<String, AsyncContext> owners = new ConcurrentHashMap<>();
        Map<String, Long> writeAllocations = new ConcurrentHashMap<>();
        AtomicInteger invoked = new AtomicInteger();
        TrackedExecutor workers = new TrackedExecutor();
        LiveServletResponseBuffers buffers = new LiveServletResponseBuffers();
        ThreadMXBean allocationMeter = allocationMeter();
        long arrayAllocation = allocationMeter == null ? 0 : arrayAllocation(allocationMeter, payload);
        if (allocationMeter == null) {
            System.out.println("Response write allocation measurement is unavailable on this JVM");
        } else {
            assertTrue(arrayAllocation >= RESPONSE_LIMIT, "could not calibrate the response array allocation");
        }
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers).responseBufferLimit(RESPONSE_LIMIT);
        if (fields) {
            server.maxHeaderSize(4096);
        }

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                invoked.incrementAndGet();
                if (StringUtils.equals(request.getRequestURI(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                String path = request.getRequestURI();
                if (path.startsWith("/refill-")) {
                    owners.put(path, owner);
                    return;
                }

                if (fields) {
                    for (int i = 0; i < 8; i++) {
                        String name = "x-retained-" + i;
                        assertEquals(fieldValue(path, i), request.getHeader(name));
                        response.setHeader(name, request.getHeader(name));
                    }
                }
                response.setHeader("x-request", path);
                if (allocationMeter == null) {
                    response.write(payload);
                } else {
                    long before = allocationMeter.getCurrentThreadAllocatedBytes();
                    response.write(payload);
                    long after = allocationMeter.getCurrentThreadAllocatedBytes();
                    writeAllocations.put(path, after - before);
                }
                assertThrows(IOException.class, () -> response.getOutputStream().write(0), "buffered response accepted more than its limit");
                owners.put(path, owner);
            }
        });
        List<Peer> peers = new ArrayList<>();
        List<Http2Stream> streams = new ArrayList<>();

        try {
            boolean secure = !StringUtils.equals(this.transport, "TCP");
            if (secure) {
                SslConfig ssl = new SslConfig();
                ssl.setSslContext(tls.server);
                ssl.setProtocols(new String[] { this.transport });
                server.ssl(ssl);
            }
            NetListen listener = ServletTestTransport.start(server, secure);
            // Four real connections avoid confusing the connection's stream limit with server admission.
            for (int i = 0; i < 4; i++) {
                peers.add(new Peer(listener.getListenPort()));
            }

            for (int i = 0; i < REQUEST_LIMIT; i++) {
                streams.add(peers.get(i % peers.size()).request("/held-" + i, fields));
            }
            await(() -> owners.size() == REQUEST_LIMIT, "all admitted responses must reach their async owner");
            workers.awaitIdle();

            assertRetainedResponses(owners, REQUEST_LIMIT, fields, buffers);
            assertWriteAllocations(writeAllocations, REQUEST_LIMIT, arrayAllocation);
            assertRejected(peers.get(0), fields);
            assertEquals(REQUEST_LIMIT, invoked.get());
            assertRetainedResponses(owners, REQUEST_LIMIT, fields, buffers);

            for (int i = 0; i < 50; i++) {
                streams.get(i).close(ErrorCode.CANCEL, null);
            }
            // Wait for RST_STREAM processing on every connection, then for server-side cleanup.
            for (Peer peer : peers) {
                peer.connection.writePingAndAwaitPong();
            }
            workers.awaitIdle();
            for (int i = 0; i < 50; i++) {
                assertTrue(owners.get("/held-" + i).isCompleted(), "cancelled async owner remains active");
            }
            assertRetainedResponses(owners, REQUEST_LIMIT - 50, fields, buffers);

            for (int i = REQUEST_LIMIT; i < REQUEST_LIMIT + 50; i++) {
                streams.add(peers.get(i % peers.size()).request("/held-" + i, fields));
            }
            await(() -> owners.size() == REQUEST_LIMIT + 50, "released slots must accept replacement responses");
            workers.awaitIdle();

            assertRetainedResponses(owners, REQUEST_LIMIT, fields, buffers);
            assertWriteAllocations(writeAllocations, REQUEST_LIMIT + 50, arrayAllocation);
            assertRejected(peers.get(1), fields);
            assertEquals(REQUEST_LIMIT + 50, invoked.get());

            for (int i = 50; i < streams.size(); i++) {
                owners.get("/held-" + i).complete();
            }
            for (int i = 50; i < streams.size(); i++) {
                Http2Stream stream = streams.get(i);
                okhttp3.Headers headers = stream.takeHeaders();
                assertEquals("200", headers.get(":status"));
                assertEquals("/held-" + i, headers.get("x-request"));
                assertEquals(Integer.toString(payload.length), headers.get("content-length"));
                if (fields) {
                    for (int field = 0; field < 8; field++) {
                        assertEquals(fieldValue("/held-" + i, field), headers.get("x-retained-" + field));
                    }
                }
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    assertArrayEquals(payload, body.readByteArray());
                }
            }
            workers.awaitIdle();
            assertRetainedResponses(owners, 0, fields, buffers);
            assertAllSlotsReusable(peers, owners, workers);

            for (Peer peer : peers) {
                peer.connection.writePingAndAwaitPong();
                Http2Stream probe = peer.request("/probe");
                assertEquals("200", probe.takeHeaders().get(":status"));
                try (BufferedSource body = Okio.buffer(probe.getSource())) {
                    assertEquals("available", body.readUtf8());
                }
            }
        } finally {
            try {
                for (Peer peer : peers) {
                    peer.close();
                }
            } finally {
                try {
                    server.stop();
                } finally {
                    workers.shutdownNow();
                    assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
                }
            }
        }
        await(() -> originalBytes == metric.totalActiveBytes() && originalAllocations == metric.totalActiveAllocations(), "native response owners must return to the allocation baseline");

        assertEquals(originalBytes, metric.totalActiveBytes());
        assertEquals(originalAllocations, metric.totalActiveAllocations());
    }

    private static void assertRejected(Peer peer, boolean fields) throws IOException, InterruptedException {
        Http2Stream rejected = peer.request("/overflow", fields);
        assertEquals("503", rejected.takeHeaders().get(":status"));
        try (BufferedSource body = Okio.buffer(rejected.getSource())) {
            assertEquals("<html><body><h1>503 Service Unavailable</h1></body></html>", body.readUtf8());
        }
        peer.connection.writePingAndAwaitPong();
    }

    private static void assertAllSlotsReusable(List<Peer> peers, Map<String, AsyncContext> owners, TrackedExecutor workers) throws Exception {
        int priorOwners = owners.size();
        List<Http2Stream> replacements = new ArrayList<>();
        for (int i = 0; i < REQUEST_LIMIT; i++) {
            replacements.add(peers.get(i % peers.size()).request("/refill-" + i));
        }
        await(() -> owners.size() == priorOwners + REQUEST_LIMIT, "completed responses must return all admission slots");
        workers.awaitIdle();
        assertRejected(peers.get(0), false);

        for (int i = 0; i < REQUEST_LIMIT; i++) {
            owners.get("/refill-" + i).complete();
            Http2Stream stream = replacements.get(i);
            assertEquals("200", stream.takeHeaders().get(":status"));
            try (BufferedSource body = Okio.buffer(stream.getSource())) {
                assertTrue(body.exhausted());
            }
        }
        workers.awaitIdle();
    }

    private static void assertRetainedResponses(Map<String, AsyncContext> owners, int expectedCount, boolean fields, LiveServletResponseBuffers buffers) throws Exception {
        int live = 0;
        int customFields = 0;
        long characters = 0;

        for (Map.Entry<String, AsyncContext> entry : owners.entrySet()) {
            AsyncContext owner = entry.getValue();
            ServletRequest request = owner.getRequest();
            ServletResponse response = owner.getResponse();
            if (owner.isCompleted()) {
                assertThrows(IOException.class, () -> response.getOutputStream().write(0), "retired response still accepts output");
                if (fields) {
                    assertFalse(request.getHeaderNames().iterator().hasNext(), "retired request retained its field entries");
                }
                continue;
            }

            live++;
            assertFalse(response.isCommitted());
            if (fields) {
                for (int i = 0; i < 8; i++) {
                    String name = "x-retained-" + i;
                    String value = request.getHeader(name);
                    assertEquals(fieldValue(entry.getKey(), i), value);
                    assertEquals(List.of(value), request.getHeaders(name));
                    customFields++;
                    characters += name.length() + value.length();
                }
            }
        }

        assertEquals(expectedCount, live);
        buffers.assertCount(expectedCount);
        if (fields) {
            assertEquals(expectedCount * 8, customFields);
            assertTrue(characters <= (long) expectedCount * 4096, "field characters exceeded the configured per-request limit");
            System.out.println("REQUEST_FIELDS live=" + live + " customFields=" + customFields + " nameValueCharacters=" + characters);
        }
    }

    private static ThreadMXBean allocationMeter() {
        if (ManagementFactory.getThreadMXBean() instanceof ThreadMXBean allocations && allocations.isThreadAllocatedMemoryEnabled()) {
            return allocations;
        }
        return null;
    }

    private static long arrayAllocation(ThreadMXBean meter, byte[] payload) {
        long before = meter.getCurrentThreadAllocatedBytes();
        byte[] copy = Arrays.copyOf(payload, payload.length);
        long after = meter.getCurrentThreadAllocatedBytes();
        Reference.reachabilityFence(copy);
        return after - before;
    }

    private static void assertWriteAllocations(Map<String, Long> writes, int expectedCount, long arrayAllocation) {
        if (arrayAllocation == 0) {
            return;
        }

        assertEquals(expectedCount, writes.size());
        // The per-thread counter includes incidental JVM allocations during the write.
        long maximum = arrayAllocation + WRITE_ALLOCATION_OVERHEAD;
        for (Map.Entry<String, Long> write : writes.entrySet()) {
            long measured = write.getValue();
            assertTrue(measured >= arrayAllocation && measured <= maximum, () -> "response write for " + write.getKey() + " allocated " + measured + " bytes, expected " + arrayAllocation + " to " + maximum);
        }
    }

    private static final class TrackedExecutor extends ThreadPoolExecutor {
        private final AtomicInteger pending = new AtomicInteger();

        private TrackedExecutor() {
            super(8, 8, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            this.pending.incrementAndGet();
            try {
                super.execute(() -> {
                    try {
                        task.run();
                    } finally {
                        this.pending.decrementAndGet();
                    }
                });
            } catch (RejectedExecutionException failure) {
                this.pending.decrementAndGet();
                throw failure;
            }
        }

        private void awaitIdle() throws InterruptedException {
            await(() -> this.pending.get() == 0, "server request worker cleanup did not finish");
        }
    }

    private static String fieldValue(String path, int index) {
        return path + ':' + index + ':' + "v".repeat(257);
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    private final class Peer implements AutoCloseable {
        private final boolean         secure = !StringUtils.equals(transport, "TCP");
        private final int             port;
        private final Http2Connection connection;

        private Peer(int port) throws Exception {
            this.port = port;
            Socket socket = new Socket();
            try {
                socket.connect(new InetSocketAddress("localhost", port), 5000);
                socket.setSoTimeout(5000);
                if (this.secure) {
                    SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(socket, "localhost", port, true);
                    socket = encrypted;
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();

                    assertEquals(transport, encrypted.getSession().getProtocol());
                    assertEquals("h2", encrypted.getApplicationProtocol());
                }
                socket.setSoTimeout(0);

                this.connection = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(socket, "localhost").build();
                this.connection.start();
            } catch (Throwable e) {
                socket.close();
                throw e;
            }
        }

        private Http2Stream request(String path) throws IOException {
            return request(path, false);
        }

        private Http2Stream request(String path, boolean fields) throws IOException {
            List<Header> headers = new ArrayList<>(List.of(new Header(":method", "GET"), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.port), new Header(":path", path)));
            if (fields) {
                for (int i = 0; i < 8; i++)
                    headers.add(new Header("x-retained-" + i, fieldValue(path, i)));
            }

            Http2Stream stream = this.connection.newStream(headers, false);
            stream.readTimeout().timeout(5, TimeUnit.SECONDS);
            this.connection.flush();
            return stream;
        }

        @Override
        public void close() {
            this.connection.close();
        }
    }
}
