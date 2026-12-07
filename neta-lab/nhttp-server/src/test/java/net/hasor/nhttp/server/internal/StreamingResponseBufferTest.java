/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import com.sun.management.ThreadMXBean;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.connector.ResponseSink;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class StreamingResponseBufferTest {
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void committedResponseReleasesBodyEvenWhileOutputStreamsRemainReachable(boolean streaming, @TempDir Path directory) throws Exception {
        Class<?>[] sources = { RetentionProcess.class, InternalServletResponse.class, HttpHeaders.class, ByteBuf.class, StringUtils.class };
        List<String> classpath = new ArrayList<>();
        for (Class<?> type : sources) {
            classpath.add(Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString());
        }

        Path log = directory.resolve("response-retention.log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process child = new ProcessBuilder(java, "-Xmx64m", "-XX:+UseSerialGC", "-cp", String.join(File.pathSeparator, classpath), RetentionProcess.class.getName(), Boolean.toString(streaming)).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(child.waitFor(15, TimeUnit.SECONDS), "response retention subprocess did not exit");
            String output = Files.readString(log);
            assertEquals(0, child.exitValue(), output);
            assertTrue(output.contains("RESPONSE_BODIES_RELEASED"), output);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    public static final class RetentionProcess {
        public static void main(String[] args) throws IOException {
            boolean streaming = Boolean.parseBoolean(args[0]);
            int chunk = 1024 * 1024;
            byte[] payload = new byte[chunk - 1];
            ResponseOutputLimits limits = ResponseOutputLimits.builder().chunkBytes(chunk).build();
            List<OutputStream> captured = new ArrayList<>();
            for (int i = 0; i < 80; i++) {
                CountingSink sink = new CountingSink();
                InternalServletResponse response = new InternalServletResponse(sink, null, chunk, limits);
                try {
                    OutputStream output = response.getOutputStream();
                    if (streaming) {
                        response.startStreaming();
                    }
                    output.write(payload);
                    response.commit();
                    if (sink.bytes != payload.length || sink.terminal != 1) {
                        throw new AssertionError("the response did not send its full body and one terminal chunk");
                    }
                    captured.add(output);
                } finally {
                    response.getResponseHeaders().release();
                }
            }
            // Each captured stream still refers to its completed response.
            Reference.reachabilityFence(captured);
            System.out.println("RESPONSE_BODIES_RELEASED");
        }
    }

    private static final class CountingSink implements ResponseSink {
        private int bytes;
        private int terminal;

        @Override
        public void sendHeaders(int statusCode, HttpHeaders headers, boolean streaming) {
        }

        @Override
        public void sendContent(ByteBuf content, boolean last) {
            if (last) {
                this.terminal++;
            }
            if (content != null) {
                this.bytes += content.readableBytes();
                content.release();
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public HttpVersion protocolVersion() {
            return HttpVersion.HTTP_1_1;
        }
    }

    @Test
    public void streamingTransitionRejectsReentrantOutputWithoutLosingItsPrefix() throws Exception {
        verifyReentrantOutput(true);
    }

    @Test
    public void streamingWriteRejectsReentrantCompletionAndFurtherWrites() throws Exception {
        verifyReentrantOutput(false);
    }

    private static void verifyReentrantOutput(boolean prefill) throws Exception {
        Sink sink = new Sink();
        var limits = net.hasor.nhttp.server.ResponseOutputLimits.builder().chunkBytes(2).build();
        InternalServletResponse response = new InternalServletResponse(sink, null, 32, limits);
        sink.response = response;
        java.util.concurrent.atomic.AtomicInteger callbacks = new java.util.concurrent.atomic.AtomicInteger();
        try {
            if (prefill) {
                response.write("prefix");
            }
            sink.reenter = () -> {
                callbacks.incrementAndGet();
                assertThrows(IOException.class, () -> response.write("nested"));
                assertThrows(IOException.class, () -> response.getOutputStream().write('x'));
                assertThrows(IOException.class, response::startStreaming);
                assertThrows(IOException.class, response::flushBuffer);
                assertThrows(IOException.class, response::commit);
            };
            response.startStreaming();
            response.write("tail");
            response.commit();

            assertEquals(prefill ? "prefixtail" : "tail", sink.body.toString(StandardCharsets.US_ASCII));
            assertEquals(1, callbacks.get());
            assertEquals(1, sink.last);
        } finally {
            response.release();
            response.getResponseHeaders().release();
        }
    }

    @Test
    public void streamingTransitionDrainsBufferedPrefixInConfiguredChunks() throws Exception {
        for (int chunk : new int[] { 7, 1000, 4096 }) {
            Sink sink = new Sink();
            var limits = net.hasor.nhttp.server.ResponseOutputLimits.builder().chunkBytes(chunk).build();
            InternalServletResponse response = new InternalServletResponse(sink, null, 65537, limits);
            sink.response = response;
            byte[] prefix = new byte[65537];
            for (int i = 0; i < prefix.length; i++)
                prefix[i] = (byte) i;
            try {
                response.write(prefix);
                assertFalse(response.isCommitted());
                response.startStreaming();
                assertTrue(sink.maxChunk <= chunk, "transition copied the entire buffered prefix: " + sink.maxChunk);
                response.write("tail");
                response.commit();
                byte[] expected = Arrays.copyOf(prefix, prefix.length + 4);
                System.arraycopy("tail".getBytes(StandardCharsets.US_ASCII), 0, expected, prefix.length, 4);

                assertArrayEquals(expected, sink.body.toByteArray());
                assertEquals(1, sink.last);
            } finally {
                response.release();
                response.getResponseHeaders().release();
            }
        }
    }

    @Test
    public void streamingTransitionReclaimsTheLargeBufferAndBoundsGrowth() throws Exception {
        java.lang.management.ThreadMXBean runtime = ManagementFactory.getThreadMXBean();
        assumeTrue(runtime instanceof ThreadMXBean tracked && tracked.isThreadAllocatedMemoryEnabled());
        ThreadMXBean allocations = (ThreadMXBean) runtime;

        for (int chunk : new int[] { 1537, 4096 }) {
            for (boolean prefill : new boolean[] { false, true }) {
                Sink sink = new Sink();
                var limits = net.hasor.nhttp.server.ResponseOutputLimits.builder().chunkBytes(chunk).build();
                InternalServletResponse response = new InternalServletResponse(sink, null, 65537, limits);
                byte[] payload = new byte[chunk];
                int firstWrite = chunk * 2 / 3;
                try {
                    if (prefill) {
                        response.write(new byte[65537]);
                    }
                    response.startStreaming();
                    int emitted = sink.body.size();

                    // Neither write fills a chunk. Measured allocations are the backing array growth.
                    long before = allocations.getCurrentThreadAllocatedBytes();
                    response.write(payload, 0, firstWrite);
                    long grewAfterTransition = allocations.getCurrentThreadAllocatedBytes() - before;
                    assertTrue(grewAfterTransition >= firstWrite, "the old large array still satisfied the write");
                    assertTrue(grewAfterTransition <= chunk + 128, "streaming overallocated: " + grewAfterTransition);

                    before = allocations.getCurrentThreadAllocatedBytes();
                    response.write(payload, firstWrite, chunk - firstWrite - 1);
                    long grewNearLimit = allocations.getCurrentThreadAllocatedBytes() - before;
                    assertTrue(grewNearLimit <= chunk + 128, "growth exceeded the chunk budget: " + grewNearLimit);
                    assertEquals(emitted, sink.body.size(), "partial writes must remain buffered");

                    response.write(payload, chunk - 1, 1);
                    response.commit();
                    assertEquals(emitted + chunk, sink.body.size());
                    assertTrue(sink.maxChunk <= chunk);
                    assertEquals(1, sink.last);
                } finally {
                    response.release();
                    response.getResponseHeaders().release();
                }
            }
        }
    }

    @Test
    public void byteOverloadsStreamPastTheLocalLimitWithoutChangingOrder() throws Exception {
        for (int limit : new int[] { 1, 7, 257 }) {
            for (int mode = 0; mode < 4; mode++) {
                Sink sink = new Sink();
                InternalServletResponse response = new InternalServletResponse(sink, null, limit);
                sink.response = response;
                byte[] data = new byte[1031];
                for (int i = 0; i < data.length; i++)
                    data[i] = (byte) i;
                try {
                    response.write("p");
                    response.startStreaming();
                    switch (mode) {
                        case 0:
                            response.write(data);
                            break;
                        case 1:
                            response.write(data, 0, data.length);
                            break;
                        case 2:
                            response.getOutputStream().write(data);
                            break;
                        default:
                            response.getOutputStream().write(data, 0, data.length);
                    }
                    response.commit();

                    assertEquals('p', sink.body.toByteArray()[0]);
                    assertArrayEquals(data, Arrays.copyOfRange(sink.body.toByteArray(), 1, sink.body.size()));
                    assertTrue(sink.maxChunk <= limit);
                    assertEquals(1, sink.headers);
                    assertEquals(1, sink.last);
                } finally {
                    response.release();
                    response.getResponseHeaders().release();
                }
            }
        }
    }

    @Test
    public void unicodeAndMalformedSurrogatesKeepJdkUtf8SemanticsAcrossTinyChunks() throws Exception {
        String data = "A\u4f60\ud83d\ude00\ud800B\udc00".repeat(200);
        for (int limit : new int[] { 1, 2, 3, 7, 17 }) {
            Sink sink = new Sink();
            InternalServletResponse response = new InternalServletResponse(sink, null, limit);
            sink.response = response;
            try {
                response.startStreaming();
                response.write(data);
                response.commit();

                assertArrayEquals(data.getBytes(StandardCharsets.UTF_8), sink.body.toByteArray());
                assertTrue(sink.maxChunk <= limit);
                assertEquals(1, sink.last);
            } finally {
                response.release();
                response.getResponseHeaders().release();
            }
        }
    }

    @Test
    public void scalarWritesAutomaticallyDrainFullStreamingBuffers() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 3);
        sink.response = response;
        try {
            response.startStreaming();
            for (int i = 0; i < 256; i++)
                response.getOutputStream().write(i);
            response.commit();
            assertEquals(256, sink.body.size());
            for (int i = 0; i < 256; i++)
                assertEquals((byte) i, sink.body.toByteArray()[i]);
            assertTrue(sink.maxChunk <= 3);
        } finally {
            response.release();
            response.getResponseHeaders().release();
        }
    }

    @Test
    public void invalidRangeDoesNotPartiallyFlushOrTerminateTheResponse() throws Exception {
        Sink sink = new Sink();
        InternalServletResponse response = new InternalServletResponse(sink, null, 3);

        try {
            response.startStreaming();
            response.write("ab");

            assertThrows(IndexOutOfBoundsException.class, () -> response.write(new byte[5], 1, Integer.MAX_VALUE));
            assertEquals(0, sink.body.size());
            response.write("cdef");
            response.commit();
            assertEquals("abcdef", sink.body.toString(StandardCharsets.UTF_8));
        } finally {
            response.release();
            response.getResponseHeaders().release();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completionCannotOvertakeAnActiveStreamingWrite() throws Exception {
        verifyHeldWrite(0);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationCanReleaseTheResponseWhileTheSinkWaits() throws Exception {
        verifyHeldWrite(1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ioWriterNeverWaitsBehindTheActiveResponseWriter() throws Exception {
        verifyHeldWrite(2);
    }

    private void verifyHeldWrite(int mode) throws Exception {
        Sink sink = new Sink();
        sink.entered = new CountDownLatch(1);
        sink.resume = new CountDownLatch(1);
        InternalServletResponse response = new InternalServletResponse(sink, null, 2);
        sink.response = response;
        var workers = Executors.newFixedThreadPool(2);
        net.hasor.neta.channel.NetManager manager = mode == 2 ? new net.hasor.neta.channel.NetManager() : null;

        try {
            response.startStreaming();
            var writing = workers.submit(() -> {
                response.write("abcdef");
                return null;
            });
            assertTrue(sink.entered.await(1, TimeUnit.SECONDS), "large write never reached bounded output");

            if (mode == 2) {
                var io = ((net.hasor.neta.channel.SoContextService) manager.getContext()).getIoExecutor();
                var rejected = io.submit(() -> {
                    assertTrue(net.hasor.neta.channel.NetChannel.isCurrentThreadInIoThread());
                    return assertThrows(IOException.class, () -> response.write("x"));
                });
                assertNotNull(rejected.get(500, TimeUnit.MILLISECONDS));
            }

            var ending = workers.submit(() -> {
                if (mode == 1) {
                    response.release();
                } else {
                    response.commit();
                }
                return null;
            });
            if (mode == 1) {
                ending.get(500, TimeUnit.MILLISECONDS);
            } else {
                assertThrows(java.util.concurrent.TimeoutException.class, () -> ending.get(100, TimeUnit.MILLISECONDS));
            }

            sink.resume.countDown();
            if (mode == 1) {
                var failed = assertThrows(java.util.concurrent.ExecutionException.class, () -> writing.get(2, TimeUnit.SECONDS));
                assertInstanceOf(IOException.class, failed.getCause());
                assertEquals("ab", sink.body.toString(StandardCharsets.UTF_8));
                assertEquals(0, sink.last);
            } else {
                writing.get(2, TimeUnit.SECONDS);
                ending.get(2, TimeUnit.SECONDS);

                assertEquals("abcdef", sink.body.toString(StandardCharsets.UTF_8));
                assertEquals(1, sink.last);
            }
        } finally {
            sink.resume.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(2, TimeUnit.SECONDS));
            if (manager != null) {
                manager.shutdown();
            }
            response.release();
            response.getResponseHeaders().release();
        }
    }

    @Test
    public void configuredChunkBudgetAlsoBoundsTheLocalStreamingCopy() throws Exception {
        Sink sink = new Sink();
        var limits = net.hasor.nhttp.server.ResponseOutputLimits.builder().chunkBytes(7).build();
        InternalServletResponse response = new InternalServletResponse(sink, null, 257, limits);

        try {
            response.startStreaming();
            response.write("x".repeat(1024));
            response.commit();

            assertEquals(7, sink.maxChunk);
            assertEquals(1024, sink.body.size());
        } finally {
            response.release();
            response.getResponseHeaders().release();
        }
    }

    @Test
    public void partialStreamingFailurePreventsFurtherWrites() throws Exception {
        Sink sink = new Sink();
        sink.fail = true;
        InternalServletResponse response = new InternalServletResponse(sink, null, 2);
        try {
            response.startStreaming();
            assertThrows(IOException.class, () -> response.write("abcdef"));
            sink.fail = false;
            assertThrows(IOException.class, () -> response.write("x"));
            response.commit();
            assertEquals(0, sink.last);
        } finally {
            response.release();
            response.getResponseHeaders().release();
        }
    }

    private static final class Sink implements ResponseSink {
        private final ByteArrayOutputStream   body = new ByteArrayOutputStream();
        private       InternalServletResponse response;
        private       int                     maxChunk;
        private       int                     headers;
        private       int                     last;
        private       boolean                 fail;
        private       Runnable                reenter;
        private       CountDownLatch          entered;
        private       CountDownLatch          resume;

        @Override
        public void sendHeaders(int status, HttpHeaders headers, boolean streaming) {
            this.headers++;
        }

        @Override
        public void sendContent(ByteBuf content, boolean last) throws IOException {
            try {
                if (this.response != null) {
                    assertFalse(Thread.holdsLock(this.response), "response monitor held during output");
                }
                if (content != null && content.readableBytes() > 0) {
                    if (this.reenter != null) {
                        Runnable callback = this.reenter;
                        this.reenter = null;
                        callback.run();
                    }
                    if (this.entered != null) {
                        this.entered.countDown();
                        try {
                            assertTrue(this.resume.await(3, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IOException(failure);
                        }
                    }

                    if (this.fail) {
                        throw new IOException("controlled output failure");
                    }

                    this.maxChunk = Math.max(this.maxChunk, content.readableBytes());
                    while (content.readableBytes() > 0)
                        this.body.write(content.readByte());
                }
                if (last) {
                    this.last++;
                }
            } finally {
                if (content != null) {
                    content.release();
                }
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public HttpVersion protocolVersion() {
            return HttpVersion.HTTP_1_1;
        }
    }
}
