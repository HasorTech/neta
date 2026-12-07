/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeHolder;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2InboundDeliveryBackpressureTest extends Http2InboundFlowControlTestSupport {
    public Http2InboundDeliveryBackpressureTest(boolean server) {
        super(server);
    }

    @Test
    public void fullDownstreamQueuePreservesObjectsAndStillAnswersPing() throws Throwable {
        verifyFullDownstreamPing(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullDownstreamPingWaitsForAnExistingVirtualWriter() throws Throwable {
        verifyFullDownstreamPing(true);
    }

    private void verifyFullDownstreamPing(boolean holdWriter) throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 4, true, paused);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean hold = new AtomicBoolean(holdWriter);
            AtomicReference<Throwable> observerFailure = new AtomicReference<>();
            SubscribeHolder observer = pipe.channel().subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, data -> {
                if (data.getData() instanceof Http2Frame frame && frame.type() == Http2FrameType.PING && hold.compareAndSet(true, false)) {
                    entered.countDown();
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) {
                            observerFailure.set(new AssertionError("writer gate timeout"));
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        observerFailure.set(failure);
                    }
                }
            });
            Future<?> writer = null;

            try {
                if (holdWriter) {
                    writer = executor.submit(() -> pipe.channel().receiveData(Http2Frame.ping(0, new byte[8])));
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    free(receiveAndOutBound(pipe));
                }
                paused.set(true);
                List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a', 'b' }), Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'c', 'd' }), Http2Frame.ping(0, new byte[8]));
                try {
                    // Another virtual writer may own delivery after receiveData returns.
                    net.hasor.cobble.concurrent.future.Future<?> delivered = pipe.channel().flush();
                    if (holdWriter) {
                        assertFalse(delivered.isDone());
                        assertFalse(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.PING && Http2Flags.ack(frame.flags())));
                        release.countDown();
                    }
                    delivered.get(3, TimeUnit.SECONDS);
                    frames.addAll(receiveAndOutBound(pipe));

                    assertTrue(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.PING && Http2Flags.ack(frame.flags())));
                    assertEquals(0, credit(frames, 0));
                    assertTrue(pipe.channelInbound().isEmpty());
                } finally {
                    free(frames);
                }
                paused.set(false);
                pipe.channel().receiveData();
                List<HttpObject> objects = receiveAndIntBound(pipe);
                try {
                    assertEquals(2, objects.size());
                    assertEquals("ab", ((HttpContent) objects.get(0)).content().getString(0, 2, java.nio.charset.StandardCharsets.US_ASCII));
                    assertEquals("cd", ((HttpContent) objects.get(1)).content().getString(0, 2, java.nio.charset.StandardCharsets.US_ASCII));
                    assertInstanceOf(LastHttpContent.class, objects.get(1));
                } finally {
                    free(objects);
                }
            } finally {
                release.countDown();
                try {
                    if (writer != null) {
                        writer.get(3, TimeUnit.SECONDS);
                    }
                } finally {
                    observer.unSubscribe();
                    executor.shutdownNow();
                    pipe.channel().closeNow();
                    free(receiveAndIntBound(pipe));
                    free(receiveAndOutBound(pipe));
                }
            }
            assertNull(observerFailure.get());
        });
    }

    @Test
    public void terminalEventWaitsForPendingContentPublication() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            AtomicInteger ends = new AtomicInteger();
            VirtualPipe pipe = open(neta, 4, true, paused, ends);

            try {
                paused.set(true);
                free(receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a' }), Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'b' })));
                assertEquals(0, ends.get());
                paused.set(false);
                pipe.channel().receiveData();
                List<HttpObject> objects = receiveAndIntBound(pipe);
                try {
                    assertEquals(2, objects.size());
                    assertInstanceOf(LastHttpContent.class, objects.get(1));
                    assertEquals(1, ends.get());
                } finally {
                    free(objects);
                }
            } finally {
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void resetDiscardsQueuedPayloadAndPreservesTerminalFailure() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 65535, true, paused);

            try {
                paused.set(true);
                ByteBufAllocatorMetric metric = pipe.channel().getContext().getByteBufAllocator().metric();
                long active = metric.totalActiveAllocations();
                List<Http2Frame> resetFrames = receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a' }), Http2Frame.data(1, 0, new byte[32768]), Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array()));

                try {
                    if (credit(resetFrames, 0) == 0) {
                        assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(frame -> frame instanceof Http2Frame && ((Http2Frame) frame).type() == Http2FrameType.WINDOW_UPDATE && ((Http2Frame) frame).streamId() == 0), 1000), "RESET did not return connection credit");
                        resetFrames.addAll(receiveAndOutBound(pipe));
                    }
                    assertEquals(32768, credit(resetFrames, 0));
                    assertEquals(active + 1, metric.totalActiveAllocations());
                } finally {
                    free(resetFrames);
                }
                paused.set(false);
                pipe.channel().receiveData();
                List<HttpObject> objects = receiveAndIntBound(pipe);
                try {
                    assertEquals(2, objects.size());
                    assertEquals(1, ((HttpContent) objects.get(0)).content().readableBytes());
                    assertInstanceOf(LastHttpContent.class, objects.get(1));
                    assertTrue(objects.get(1).isBad());

                    List<Http2Frame> frames = receiveAndOutBound(pipe);
                    try {
                        assertEquals(0, credit(frames, 1));
                    } finally {
                        free(frames);
                    }
                } finally {
                    free(objects);
                }
            } finally {
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void oneSlotPreservesAllObjectsFromEndStreamHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 65535, true, paused);

            try {
                if (!this.server) {
                    DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY);
                    request.scheme("https");
                    request.streamId(5);
                    free(sendAndOutBound(pipe, request));
                }
                paused.set(true);
                Http2Frame headers = initialHeaders(5, new HpackEncoder(4096));
                free(receiveAndOutBound(pipe, Http2Frame.headers(5, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, headers.payload())));
                paused.set(false);
                pipe.channel().receiveData();
                List<HttpObject> objects = receiveAndIntBound(pipe);
                try {
                    assertEquals(3, objects.size());
                    assertTrue(this.server ? objects.get(0) instanceof HttpRequest : objects.get(0) instanceof HttpResponse);
                    assertInstanceOf(LastHttpHeaders.class, objects.get(1));
                    assertInstanceOf(LastHttpContent.class, objects.get(2));
                    for (HttpObject object : objects) {
                        assertEquals(5, object.streamId());
                        assertFalse(object.isBad());
                    }
                } finally {
                    free(objects);
                }
            } finally {
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void oneSlotPreservesTrailersAfterQueuedBody() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 65535, true, paused);
            HttpHeaders trailers = headers("x-end", "yes");

            try {
                paused.set(true);
                byte[] block = new HpackEncoder(4096).encode(trailers);
                free(receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a' }), Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, block)));
                paused.set(false);
                pipe.channel().receiveData();
                List<HttpObject> objects = receiveAndIntBound(pipe);
                try {
                    assertEquals(3, objects.size());
                    assertEquals(1, ((HttpContent) objects.get(0)).content().readableBytes());
                    assertInstanceOf(TrailerHttpHeaders.class, objects.get(1));
                    assertEquals("yes", ((HttpHeaders) objects.get(1)).getString("x-end"));
                    assertInstanceOf(LastHttpContent.class, objects.get(2));
                } finally {
                    free(objects);
                }
            } finally {
                trailers.release();
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void stalledConsumerHasBoundedMetadataAndReleasesBacklogOnError() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 65535, true, paused);
            ByteBufAllocatorMetric metric = pipe.channel().getContext().getByteBufAllocator().metric();
            long active = metric.totalActiveAllocations();

            try {
                paused.set(true);
                Http2Frame[] frames = new Http2Frame[1100];
                for (int i = 0; i < frames.length; i++) {
                    frames[i] = Http2Frame.data(1, 0, new byte[] { 'x' });
                }

                List<Http2Frame> errors = receiveAndOutBound(pipe, (Object[]) frames);
                try {
                    assertTrue(pipe.channel().isClose(), "metadata overflow did not initiate close");
                    pipe.channel().close().get(3, TimeUnit.SECONDS);
                    errors.addAll(receiveAndOutBound(pipe));

                    assertError(errors, Http2FrameType.GOAWAY, Http2ErrorCode.ENHANCE_YOUR_CALM);
                    assertTrue(pipe.channelInbound().isEmpty());
                    assertTrue(metric.totalActiveAllocations() <= active + 1);
                } finally {
                    free(errors);
                }
            } finally {
                pipe.channel().closeNow();
                assertTrue(waitUntil(() -> metric.totalActiveAllocations() <= active, 2000), "pending payloads leaked");
            }
        });
    }
}
