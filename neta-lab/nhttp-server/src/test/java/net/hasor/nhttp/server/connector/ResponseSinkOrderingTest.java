/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.internal.InternalServletResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class ResponseSinkOrderingTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledHeaderWaitDoesNotSignalUnchangedCapacity() throws Exception {
        verifyCancelledWaitSignal(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledBodyWaitDoesNotSignalUnchangedCapacity() throws Exception {
        verifyCancelledWaitSignal(true);
    }

    private void verifyCancelledWaitSignal(boolean body) throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0, 5000)) {
            HttpResponseSink sibling = new HttpResponseSink(h.context, HttpVersion.HTTP_2_0, 9, ResponseOutputLimits.DEFAULT);
            HttpResponseSink cancelled = new HttpResponseSink(h.context, HttpVersion.HTTP_2_0, 11, ResponseOutputLimits.DEFAULT);
            if (body) {
                h.sink.sendHeaders(200, null, true);
                sibling.sendHeaders(200, null, true);
            }
            h.holdOutput();
            var workers = Executors.newFixedThreadPool(2);
            List<java.util.concurrent.Future<?>> writes = new ArrayList<>();
            CountDownLatch cancellationStarted = new CountDownLatch(1);
            CountDownLatch releaseCancellation = new CountDownLatch(1);

            try {
                for (HttpResponseSink sink : new HttpResponseSink[] { h.sink, sibling }) {
                    writes.add(workers.submit(() -> {
                        if (body) {
                            sink.sendContent(ByteBuf.wrap(new byte[] { 42 }), true);
                        } else {
                            sink.sendHeaders(200, null, false);
                        }
                        return null;
                    }));
                }

                List<Future<NetChannel>> obsolete = List.of(h.channel.nextWait(), h.channel.nextWait());
                obsolete.get(1).onCancel(wait -> {
                    cancellationStarted.countDown();
                    try {
                        assertTrue(releaseCancellation.await(3, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                });
                cancelled.cancel();

                // Deliver the second cancellation once the first writer has subscribed again.
                assertTrue(cancellationStarted.await(3, TimeUnit.SECONDS));
                Future<NetChannel> firstReplacement = h.channel.nextWait();
                releaseCancellation.countDown();
                List<Future<NetChannel>> current = List.of(firstReplacement, h.channel.nextWait());
                for (Future<NetChannel> wait : obsolete) {
                    assertTrue(wait.isCancelled());
                }
                assertFalse(h.channel.isWritable());
                assertNull(h.channel.waits.poll(150, TimeUnit.MILLISECONDS), "cancelled waits caused another admission attempt");
                for (Future<NetChannel> wait : current) {
                    assertFalse(wait.isDone());
                }
                for (var write : writes) {
                    assertFalse(write.isDone());
                }

                h.releaseOutput();
                for (var write : writes) {
                    write.get(3, TimeUnit.SECONDS);
                }
                assertTrue(current.stream().allMatch(Future::isDone));
                assertTrue(current.stream().anyMatch(wait -> !wait.isCancelled() && wait.getCause() == null));
                assertTrue(h.channel.waits.stream().allMatch(Future::isDone));
            } finally {
                releaseCancellation.countDown();
                h.releaseOutput();
                workers.shutdownNow();
                assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionResumesAfterEncodedOutputRelease() throws Exception {
        verifyHeaderAdmission(0, 200);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void informationalHeaderAdmissionResumesWithoutCommittingFinalResponse() throws Exception {
        verifyHeaderAdmission(0, 103);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionTimeoutIsBounded() throws Exception {
        verifyHeaderAdmission(1, 200);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionWakesOnCancellation() throws Exception {
        verifyHeaderAdmission(2, 200);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionWakesOnConnectionClose() throws Exception {
        verifyHeaderAdmission(3, 200);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionPreservesInterruption() throws Exception {
        verifyHeaderAdmission(4, 200);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionNeverWaitsOnIoExecutor() throws Exception {
        verifyHeaderAdmission(5, 200);
    }

    private void verifyHeaderAdmission(int mode, int status) throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version, mode == 1 ? 100 : 5000)) {
                h.holdOutput();
                var producer = Executors.newSingleThreadExecutor();
                AtomicReference<Thread> writing = new AtomicReference<>();
                CountDownLatch entered = new CountDownLatch(1);
                CompletableFuture<Throwable> outcome = new CompletableFuture<>();

                Runnable send = () -> {
                    writing.set(Thread.currentThread());
                    entered.countDown();
                    try {
                        h.sink.sendHeaders(status, null, false);
                        outcome.complete(null);
                    } catch (Throwable failure) {
                        outcome.complete(mode == 4 && !Thread.currentThread().isInterrupted() ? new AssertionError("interrupt flag cleared", failure) : failure);
                    }
                };

                try {
                    if (mode == 5) {
                        ((SoContextService) h.manager.getContext()).getIoExecutor().execute(send);
                    } else {
                        producer.execute(send);
                    }
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    if (mode != 1 && mode != 5) {
                        assertThrows(java.util.concurrent.TimeoutException.class, () -> outcome.get(100, TimeUnit.MILLISECONDS));
                        assertTrue(h.statuses.isEmpty());
                        if (mode == 0) {
                            h.releaseOutput();
                        } else if (mode == 2) {
                            h.sink.cancel();
                        } else if (mode == 3) {
                            h.channel.closeNow();
                        } else {
                            writing.get().interrupt();
                        }
                    }
                    Throwable failure = outcome.get(mode == 5 ? 1 : 3, TimeUnit.SECONDS);
                    if (mode == 0) {
                        assertNull(failure);
                        assertEquals(List.of(status), h.statuses);
                        if (status == 103) {
                            h.sink.sendHeaders(200, null, false);
                            assertEquals(List.of(103, 200), h.statuses);
                        }
                    } else {
                        assertInstanceOf(IOException.class, failure, String.valueOf(failure));
                        if (mode == 4) {
                            assertInstanceOf(InterruptedIOException.class, failure);
                        }
                        assertTrue(h.statuses.isEmpty());
                        if (version.majorVersion() >= 2 && mode != 3) {
                            assertFalse(h.channel.isClose());
                        }
                    }
                } finally {
                    h.releaseOutput();
                    producer.shutdownNow();
                    assertTrue(producer.awaitTermination(3, TimeUnit.SECONDS));
                }
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionNeverWaitsInsidePipeline() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version, 5000)) {
                h.holdOutput();
                h.run(sink -> {
                    assertTrue(NetChannel.isCurrentThreadInPipeline());
                    assertThrows(IOException.class, () -> sink.sendHeaders(200, null, false));
                });
                assertTrue(h.statuses.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void automaticContinueDoesNotBypassHeaderAdmission() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version, 5000)) {
                h.holdOutput();
                h.run(HttpResponseSink::sendContinue);

                assertTrue(h.statuses.isEmpty());
                assertEquals(version.majorVersion() < 2, h.channel.isClose());
            }
        }
    }

    @Test
    public void completedBufferedResponseRejectsLateConvenienceWrites() throws Exception {
        verifyLateWrites(false, false);
    }

    @Test
    public void completedStreamingResponseRejectsLateConvenienceWrites() throws Exception {
        verifyLateWrites(true, false);
    }

    @Test
    public void completedBufferedResponseRejectsCapturedOutputStreamWrites() throws Exception {
        verifyLateWrites(false, true);
    }

    @Test
    public void completedStreamingResponseRejectsCapturedOutputStreamWrites() throws Exception {
        verifyLateWrites(true, true);
    }

    private void verifyLateWrites(boolean streaming, boolean raw) throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version)) {
                h.run(sink -> {
                    InternalServletResponse response = new InternalServletResponse(sink, null);
                    OutputStream output = response.getOutputStream();

                    try {
                        response.write("before");
                        if (streaming) {
                            response.startStreaming();
                        }
                        response.commit();
                        int batches = h.batches.size();
                        if (raw) {
                            assertThrows(IOException.class, () -> output.write(1));
                            assertThrows(IOException.class, () -> output.write(new byte[] { 1 }));
                            assertThrows(IOException.class, () -> output.write(new byte[] { 1, 2 }, 1, 1));
                            assertThrows(IOException.class, output::flush);
                        } else {
                            assertThrows(IOException.class, () -> response.write("late"));
                            assertThrows(IOException.class, () -> response.write(new byte[] { 1 }));
                            assertThrows(IOException.class, () -> response.write(new byte[] { 1, 2 }, 1, 1));
                            assertThrows(IOException.class, response::flushBuffer);
                        }
                        response.commit();

                        assertThrows(IOException.class, response::startStreaming);
                        assertThrows(IllegalStateException.class, response::reset);
                        assertEquals(batches, h.batches.size(), "late calls emitted more output");
                    } catch (IOException failure) {
                        throw new AssertionError(failure);
                    } finally {
                        response.getResponseHeaders().release();
                    }
                });
            }
        }
    }

    @Test
    public void informationalHeadersDoNotClaimTheFinalResponse() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (boolean streaming : new boolean[] { false, true }) {
                try (Harness h = new Harness(version)) {
                    DefaultHttpHeaders headers = new DefaultHttpHeaders();
                    try {
                        headers.setHeader("link", "</style.css>; rel=preload");
                        h.run(sink -> sink.sendHeaders(103, headers, streaming));

                        assertNull(h.transferCoding);
                        assertNull(h.contentLength);
                        assertEquals(List.of(List.of(DefaultFullHttpResponse.class)), h.batches);
                        h.run(sink -> sink.sendHeaders(103, headers, streaming));
                        h.run(sink -> sink.sendHeaders(200, headers, false));
                        h.run(sink -> sink.sendContent(ByteBuf.EMPTY, true));

                        assertEquals(List.of(103, 103, 200), h.statuses);
                        assertEquals("</style.css>; rel=preload", headers.getString("link"));
                    } finally {
                        headers.release();
                    }
                }
            }
        }
    }

    @Test
    public void rejectionAfterInformationalHeadersStillSendsAFinalResponse() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version)) {
                DefaultHttpHeaders headers = new DefaultHttpHeaders();
                try {
                    h.run(sink -> sink.sendHeaders(103, headers, false));
                    h.run(sink -> sink.reject(503, "busy").run());
                    assertEquals(List.of(103, 503), h.statuses);
                } finally {
                    headers.release();
                }
            }
        }
    }

    @Test
    public void informationalResponseDoesNotAcceptAContentChunk() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version)) {
                DefaultHttpHeaders headers = new DefaultHttpHeaders();
                ByteBuf unexpected = ByteBuf.wrap(new byte[] { 1 });

                try {
                    h.run(sink -> {
                        sink.sendHeaders(103, headers, false);
                        assertThrows(IllegalStateException.class, () -> sink.sendContent(unexpected, true));
                    });
                    assertEquals(0, unexpected.refCnt());
                    h.run(sink -> sink.sendHeaders(200, headers, false));
                    assertEquals(List.of(103, 200), h.statuses);
                } finally {
                    headers.release();
                    if (unexpected.refCnt() > 0) {
                        unexpected.release();
                    }
                }
            }
        }
    }

    @Test
    public void informationalHeadersCannotFollowFinalHeadersOrAnUpgrade() throws Exception {
        for (int status : new int[] { 101, 200 }) {
            try (Harness h = new Harness(HttpVersion.HTTP_1_1)) {
                DefaultHttpHeaders headers = new DefaultHttpHeaders();
                try {
                    h.run(sink -> {
                        sink.sendHeaders(status, headers, false);
                        assertThrows(IllegalStateException.class, () -> sink.sendHeaders(103, headers, false));
                    });
                    assertEquals(List.of(status), h.statuses);
                } finally {
                    headers.release();
                }
            }
        }
    }

    @Test
    public void representationLengthHeaderIsNotReplacedByTheEmptyBody() throws Exception {
        verifyServletLength(response -> response.setHeader("content-length", "42"), "42");
    }

    @Test
    public void lengthSetterAndHeaderShareOneOrderedValue() throws Exception {
        verifyServletLength(response -> {
            response.setContentLength(99);
            assertEquals("99", response.getHeader("Content-Length"));
            response.setHeader("CONTENT-LENGTH", "42");
        }, "42");
        verifyServletLength(response -> {
            response.setHeader("Content-Length", "99");
            response.setContentLength(42);
            assertEquals("42", response.getHeader("content-length"));
        }, "42");
    }

    @Test
    public void clearingExplicitLengthRestoresAutomaticLength() throws Exception {
        verifyServletLength(response -> {
            response.setHeader("Content-Length", "99");
            response.setContentLength(-1);
            assertFalse(response.containsHeader("Content-Length"));
        }, "0");
    }

    @Test
    public void resetDoesNotRetainExplicitLength() throws Exception {
        verifyServletLength(response -> {
            response.setContentLength(99);
            response.reset();
        }, "0");
    }

    @Test
    public void sendErrorReplacesTheOldBodyLength() throws Exception {
        for (boolean field : new boolean[] { false, true }) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                try (Harness h = new Harness(version)) {
                    h.run(sink -> {
                        InternalServletResponse response = new InternalServletResponse(sink, null);
                        if (field) {
                            response.setHeader("Content-Length", "99");
                        } else {
                            response.setContentLength(99);
                        }
                        try {
                            response.write("abandoned");
                            response.sendError(400, "bad");
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    });
                    assertEquals(Integer.toString("<html><body><h1>400 bad</h1></body></html>".length()), h.contentLength);
                    assertEquals(List.of(400), h.statuses);
                }
            }
        }
    }

    @Test
    public void explicitLengthsReachTheCodecWithoutNarrowingOrRepair() throws Exception {
        verifyServletLength(response -> response.setContentLength(Long.MAX_VALUE), Long.toString(Long.MAX_VALUE));
        verifyServletLength(response -> response.setHeader("Content-Length", "invalid"), "invalid");
        verifyServletLength(response -> response.setHeader("Content-Length", "0"), "0");
    }

    @Test
    public void streamingHttp2RetainsTheExplicitLengthSetter() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            h.run(sink -> {
                InternalServletResponse response = new InternalServletResponse(sink, null);
                response.setContentLength(42);
                try {
                    response.startStreaming();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            });
            assertEquals("42", h.contentLength);
        }
    }

    private void verifyServletLength(Consumer<InternalServletResponse> configure, String expected) throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version)) {
                h.run(sink -> {
                    InternalServletResponse response = new InternalServletResponse(sink, null);
                    configure.accept(response);
                    try {
                        response.commit();
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
                assertEquals(expected, h.contentLength, version.toString());
            }
        }
    }

    @Test
    public void bodylessServletResponsesDoNotInventContentLength() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (int status : new int[] { 204, 304 }) {
                try (Harness h = new Harness(version)) {
                    h.run(sink -> {
                        InternalServletResponse response = new InternalServletResponse(sink, null);
                        response.setStatus(status);
                        try {
                            response.commit();
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    });
                    assertNull(h.contentLength, version + "/" + status);
                }
            }
        }
    }

    @Test
    public void notModifiedKeepsExplicitRepresentationLength() throws Exception {
        for (boolean field : new boolean[] { false, true }) {
            try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
                h.run(sink -> {
                    InternalServletResponse response = new InternalServletResponse(sink, null);
                    response.setStatus(304);
                    if (field) {
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "42");
                    } else {
                        response.setContentLength(42);
                    }
                    try {
                        response.commit();
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                });
                assertEquals("42", h.contentLength);
            }
        }
    }

    @Test
    public void continueIsBodylessAndDoesNotConsumeTheFinalResponse() throws Exception {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            try (Harness h = new Harness(version)) {
                h.run(sink -> {
                    sink.sendContinue();
                    sink.sendContinue();
                });
                assertEquals(List.of(100), h.statuses);
                assertNull(h.contentLength);
                assertNull(h.transferCoding);
                h.run(sink -> sink.sendHeaders(200, new DefaultHttpHeaders(), false));
                h.run(HttpResponseSink::sendContinue);
                assertEquals(List.of(100, 200), h.statuses);
            }
        }
    }

    @Test
    public void rejectionAndHttp10NeverSendAutomaticContinue() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_1_0)) {
            h.run(HttpResponseSink::sendContinue);
            assertTrue(h.batches.isEmpty());
        }
        try (Harness h = new Harness(HttpVersion.HTTP_1_1)) {
            h.run(sink -> {
                sink.reject(417, "Expectation Failed");
                sink.sendContinue();
            });
            assertTrue(h.batches.isEmpty());
        }
    }

    @Test
    public void http1_headersAreSentAsSingleBatch() throws Exception {
        verifyHeaders(HttpVersion.HTTP_1_1, "chunked");
    }

    @Test
    public void http2_headersAreSentAsSingleBatch() throws Exception {
        verifyHeaders(HttpVersion.HTTP_2_0, null);
    }

    @Test
    public void http10StreamingDoesNotInventChunkedEncoding() throws Exception {
        verifyHeaders(HttpVersion.HTTP_1_0, null);
    }

    private void verifyHeaders(HttpVersion version, String transferCoding) throws Exception {
        try (Harness h = new Harness(version)) {
            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain");
            h.run(sink -> sink.sendHeaders(200, headers, true));

            assertEquals(List.of(List.of(DefaultHttpResponse.class, DefaultLastHttpHeaders.class)), h.batches);
            assertEquals(transferCoding, h.transferCoding);
            assertEquals(version.majorVersion() >= 2 ? 7L : -1L, h.lastStreamId);
            headers.release();
        }
    }

    @Test
    public void rejectionClaimsOutputBeforeItsDeferredResponseRuns() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            AtomicReference<Runnable> rejection = new AtomicReference<>();
            h.run(sink -> rejection.set(sink.reject(503, "Service Unavailable")));
            ByteBuf late = ByteBuf.wrap(new byte[] { 1, 2 });
            h.run(sink -> {
                sink.sendHeaders(200, new DefaultHttpHeaders(), false);
                sink.sendContent(late, true);
                assertNull(sink.reject(413, "Payload Too Large"));
            });

            assertEquals(0, late.refCnt());
            assertTrue(h.batches.isEmpty());
            h.run(sink -> rejection.get().run());
            assertEquals(List.of(List.of(DefaultFullHttpResponse.class)), h.batches);
        }
    }

    @Test
    public void cancelledResponseDoesNotRunDeferredRejection() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            AtomicReference<Runnable> rejection = new AtomicReference<>();
            h.run(sink -> rejection.set(sink.reject(503, "busy")));
            h.run(HttpResponseSink::cancel);
            h.run(sink -> rejection.get().run());
            assertTrue(h.batches.isEmpty());
        }
    }

    @Test
    public void deferredRejectionIsOneShot() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            h.run(sink -> {
                Runnable rejection = sink.reject(503, "busy");
                rejection.run();
                rejection.run();
            });
            assertEquals(List.of(503), h.statuses);
        }
    }

    @Test
    public void emptyAndLateContentHaveOneTerminalOwner() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            ByteBuf empty = ByteBuf.wrap(new byte[0]);
            ByteBuf terminal = ByteBuf.wrap(new byte[0]);
            ByteBuf late = ByteBuf.wrap(new byte[] { 1 });
            h.run(sink -> {
                sink.sendHeaders(200, new DefaultHttpHeaders(), false);
                sink.sendContent(empty, false);
                sink.sendContent(terminal, true);
                sink.sendContent(late, false);
            });

            assertEquals(0, empty.refCnt());
            assertEquals(0, terminal.refCnt());
            assertEquals(0, late.refCnt());
            assertEquals(List.of(List.of(DefaultHttpResponse.class, DefaultLastHttpHeaders.class), List.of(LastHttpContent.class)), h.batches);
        }
    }

    @Test
    public void rejectingVisibleHeadersDoesNotAppendAnotherResponse() throws Exception {
        try (Harness h = new Harness(HttpVersion.HTTP_2_0)) {
            h.run(sink -> {
                sink.sendHeaders(200, new DefaultHttpHeaders(), true);
                sink.reject(503, "Service Unavailable").run();
                sink.sendHeaders(500, new DefaultHttpHeaders(), false);
            });
            assertEquals(List.of(List.of(DefaultHttpResponse.class, DefaultLastHttpHeaders.class)), h.batches);
        }
    }

    private interface SinkAction {
        void accept(HttpResponseSink sink) throws IOException;
    }

    private static final class Harness implements AutoCloseable {
        private final NetManager           manager  = new NetManager();
        private final List<List<Class<?>>> batches  = new ArrayList<>();
        private final List<Integer>        statuses = new ArrayList<>();
        private final ObservedChannel      channel;
        private final HoldingTransport     transport;
        private       String               transferCoding;
        private       String               contentLength;
        private       long                 lastStreamId;
        private       Throwable            failure;
        private       HttpResponseSink     sink;
        private       ProtoContext         context;

        private Harness(HttpVersion version) throws Exception {
            this(version, 1000);
        }

        private Harness(HttpVersion version, long timeout) throws Exception {
            SoContextService service = (SoContextService) this.manager.getContext();
            this.transport = new HoldingTransport(service);
            this.channel = new ObservedChannel(this.transport, service, init -> {
                init.addLastEncoder("observe", (context, src, dst) -> {
                    List<Class<?>> batch = new ArrayList<>();
                    while (src.hasMore()) {
                        Object raw = src.takeMessage();
                        if (raw instanceof ByteBuf) {
                            dst.offerMessage(raw);
                            continue;
                        }

                        HttpObject message = (HttpObject) raw;
                        try {
                            batch.add(message instanceof DefaultFullHttpResponse ? DefaultFullHttpResponse.class : message instanceof DefaultHttpContent && message instanceof LastHttpContent ? LastHttpContent.class : message.getClass());
                            this.lastStreamId = message.streamId();
                            if (message instanceof HttpResponse response) {
                                this.statuses.add(response.status().code());
                            }
                            if (message instanceof HttpHeaders headers) {
                                this.transferCoding = headers.getString(HttpHeaderNames.TRANSFER_ENCODING);
                                this.contentLength = headers.getString(HttpHeaderNames.CONTENT_LENGTH);
                            }
                        } finally {
                            message.release();
                        }
                    }
                    if (!batch.isEmpty()) {
                        this.batches.add(batch);
                    }
                    return ProtoStatus.Next;
                });
                init.addLastDecoder("writer", new ProtoHandler<SinkAction, Object>() {
                    @Override
                    public void onInit(String name, int capacity, ProtoContext context) {
                        Harness.this.context = context;
                        sink = new HttpResponseSink(context, version, version.majorVersion() >= 2 ? 7 : -1, ResponseOutputLimits.builder().writeTimeoutMillis(timeout).build());
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<SinkAction> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            try {
                                src.takeMessage().accept(sink);
                            } catch (Throwable e) {
                                failure = e;
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            });
            try {
                service.initChannel(this.channel, true);
            } catch (Throwable failure) {
                this.manager.shutdown();
                throw new AssertionError("response test channel initialization failed", failure);
            }
            // Outside a callback this root context publishes already encoded objects directly.
            this.channel.subscribe(p -> p.isOutbound() && p.isSuccess() && p.getData() instanceof HttpResponse, SubscribeMode.SYNC, p -> this.statuses.add(((HttpResponse) p.getData()).status().code()));
        }

        private void run(SinkAction action) {
            this.channel.receiveData(action);
            assertNull(this.failure);
        }

        private void holdOutput() {
            this.channel.setSendBufferWatermarks(0, 1);
            this.transport.holdNext = true;
            this.channel.sendData(ByteBuf.wrap(new byte[] { 1 }));
            assertNotNull(this.transport.held.get());
            assertFalse(this.channel.isWritable());
        }

        private void releaseOutput() {
            SoSndData pending = this.transport.held.getAndSet(null);
            if (pending != null) {
                pending.completed();
            }
        }

        @Override
        public void close() throws Exception {
            releaseOutput();
            this.manager.shutdown();
        }
    }

    private static final class ObservedChannel extends VrtChannel {
        private final LinkedBlockingQueue<Future<NetChannel>> waits = new LinkedBlockingQueue<>();

        private ObservedChannel(HoldingTransport transport, SoContextService service, ProtoInitializer initializer) throws IOException {
            super(transport.getChannelId(), new NetMonitor(), null, VrtMode.Server, initializer, transport, service);
        }

        @Override
        public Future<NetChannel> whenWritable() {
            Future<NetChannel> wait = super.whenWritable();
            this.waits.add(wait);
            return wait;
        }

        private Future<NetChannel> nextWait() throws InterruptedException {
            Future<NetChannel> wait = this.waits.poll(3, TimeUnit.SECONDS);
            assertNotNull(wait, "writer did not register for output capacity");
            return wait;
        }
    }

    private static final class HoldingTransport implements AsyncChannel {
        private final    SoContextService           service;
        private final    VrtSoConfig                config  = VrtSoConfig.asServer();
        private final    VrtSocketAddress           address = new VrtSocketAddress(1);
        private final    AtomicReference<SoSndData> held    = new AtomicReference<>();
        private final    AtomicBoolean              writing = new AtomicBoolean();
        private volatile boolean                    open    = true;
        private volatile boolean                    holdNext;

        private HoldingTransport(SoContextService service) {
            this.service = service;
        }

        @Override
        public long getChannelId() {
            return 1;
        }

        @Override
        public SoConfig getSoConfig() {
            return this.config;
        }

        @Override
        public SocketAddress getLocalAddress() {
            return this.address;
        }

        @Override
        public SocketAddress getRemoteAddress() {
            return this.address;
        }

        @Override
        public boolean supportsInputShutdown() {
            return false;
        }

        @Override
        public Future<Void> shutdownInput() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isInputShutdown() {
            return false;
        }

        @Override
        public boolean supportsOutputShutdown() {
            return false;
        }

        @Override
        public void shutdownOutput() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isOutputShutdown() {
            return false;
        }

        @Override
        public boolean isOpen() {
            return this.open;
        }

        @Override
        public void close() {
            this.open = false;
        }

        @Override
        public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
            throw new UnsupportedOperationException();
        }

        @Override
        @SuppressWarnings("deprecation") // The virtual transport publishes outbound data to the test peer.
        public void write(NetChannel channel, SoSndContext queue) {
            if (!this.writing.compareAndSet(false, true)) {
                return;
            }

            do {
                try {
                    SoSndData next;
                    while ((next = queue.popData()) != null) {
                        if (this.holdNext) {
                            this.holdNext = false;
                            this.held.set(next);
                        } else {
                            try {
                                while (next.hasReadable()) {
                                    this.service.trigger(PlayLoadObject.of(channel, next.transferTake(), false, true));
                                }
                                next.completed();
                            } catch (Throwable failure) {
                                next.failed(failure);
                                throw failure;
                            }
                        }
                    }
                } finally {
                    this.writing.set(false);
                }
            } while (!queue.isEmpty() && this.writing.compareAndSet(false, true));
        }
    }
}
