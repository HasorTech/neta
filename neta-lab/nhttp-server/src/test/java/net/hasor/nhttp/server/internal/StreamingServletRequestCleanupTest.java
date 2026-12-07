/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class StreamingServletRequestCleanupTest {
    private NetManager network;
    private NetChannel channel;

    @BeforeEach
    public void open() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(2);
        config.setTaskThreads(2);
        this.network = new NetManager(config);
        this.channel = this.network.connectSync(new VrtSocketAddress(1), init -> {
        }, VrtSoConfig.asServer());
    }

    @AfterEach
    public void close() throws Exception {
        if (this.network != null) {
            this.network.shutdown();
        }
    }

    @Test
    public void failedChannelCloseStillReleasesCachedBody() {
        verifyRelease(false, true, new IllegalStateException("close failed"));
    }

    @Test
    public void channelCloseErrorStillReleasesCachedBody() {
        verifyRelease(false, true, new AssertionError("close failed"));
    }

    @Test
    public void failedChannelCloseStillReleasesStreamedParts() {
        verifyRelease(true, false, new IllegalStateException("close failed"));
    }

    @Test
    public void failedChannelCloseStillReleasesPartsAndCachedBody() {
        verifyRelease(true, true, new IllegalStateException("close failed"));
    }

    @Test
    public void channelCloseErrorStillReleasesPartsAndCachedBody() {
        verifyRelease(true, true, new AssertionError("close failed"));
    }

    private void verifyRelease(boolean multipart, boolean cached, Throwable failure) {
        AtomicInteger closes = new AtomicInteger();
        InternalBodyChannel body = new InternalBodyChannel(1, BackpressureStrategy.FAST_FAIL, this.channel) {
            @Override
            public void close() {
                super.close();
                if (closes.incrementAndGet() == 1) {
                    rethrow(failure);
                }
            }
        };

        DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader(HttpHeaderNames.CONTENT_TYPE, multipart ? "multipart/form-data; boundary=b" : "application/octet-stream");
        StreamingServletRequest request = new StreamingServletRequest(line, headers, body, this.channel, false, null, 100);
        List<ByteBuf> owned = new ArrayList<>();
        ByteBuf input = ascii(multipart ? "--b\r\nContent-Disposition: form-data; name=\"one\"\r\n\r\nfirst\r\n" + "--b\r\nContent-Disposition: form-data; name=\"two\"\r\n\r\nsecond\r\n--b--\r\n" : "payload");

        try {
            assertTrue(body.offer(new DefaultLastHttpContent(input)));
            if (cached) {
                owned.add(request.getBody());
            }
            if (multipart) {
                List<FileUpload> parts = request.getFileUploads();
                assertEquals(2, parts.size());
                for (FileUpload part : parts)
                    owned.add(part.content());
            }

            assertEquals(0, input.refCnt());
            assertSame(failure, assertThrows(failure.getClass(), request::release));
            assertTrue(body.isClosed());

            request.release();
            assertEquals(1, closes.get(), "request cleanup must be idempotent after failure");
            for (ByteBuf buffer : owned)
                assertEquals(0, buffer.refCnt(), "cached request content survived failed cleanup");
        } finally {
            // Keep the negative implementation's abandoned caches out of other test cases.
            for (ByteBuf buffer : owned)
                if (buffer.refCnt() > 0) {
                    buffer.release();
                }
            if (input.refCnt() > 0) {
                input.release();
            }
            line.release();
            headers.release();
        }
    }

    @Test
    public void rawReadFailureSurvivesQueuedCleanupFailure() {
        verifyReadFailure("raw", false);
    }

    @Test
    public void formReadFailureSurvivesQueuedCleanupFailure() {
        verifyReadFailure("form", false);
    }

    @Test
    public void multipartReadFailureSurvivesQueuedCleanupFailure() {
        verifyReadFailure("multipart", false);
    }

    @Test
    public void discardFailureSurvivesQueuedCleanupFailure() {
        verifyReadFailure("discard", false);
    }

    @Test
    public void rawReadFailureSurvivesQueuedCleanupError() {
        verifyReadFailure("raw", true);
    }

    @Test
    public void anIdenticalReadAndCleanupFailureIsNotSuppressedOntoItself() {
        InternalBodyChannel body = new InternalBodyChannel(2, BackpressureStrategy.FAST_FAIL, this.channel);
        DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        StreamingServletRequest request = new StreamingServletRequest(line, headers, body, this.channel, false, null, 100);
        RuntimeException failure = new IllegalStateException("same read and cleanup failure");
        ByteBuf first = ascii("first"), queued = ascii("queued");

        try {
            assertTrue(body.offer(new DefaultHttpContent(first) {
                @Override
                public ByteBuf content() {
                    throw failure;
                }
            }));
            assertTrue(body.offer(new DefaultLastHttpContent(queued) {
                @Override
                public void release() {
                    super.release();
                    throw failure;
                }
            }));

            assertSame(failure, assertThrows(IllegalStateException.class, request::getBody));
            assertEquals(0, failure.getSuppressed().length);
            assertSame(failure, assertThrows(IllegalStateException.class, request::getBody));
            assertEquals(0, first.refCnt());
            assertEquals(0, queued.refCnt());
            request.release();
            request.release();
        } finally {
            body.close();
            if (first.refCnt() > 0) {
                first.release();
            }
            if (queued.refCnt() > 0) {
                queued.release();
            }
            line.release();
            headers.release();
        }
    }

    private void verifyReadFailure(String mode, boolean error) {
        InternalBodyChannel body = new InternalBodyChannel(3, BackpressureStrategy.FAST_FAIL, this.channel);
        DefaultHttpRequest line = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload?query=one");
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.setHeader(HttpHeaderNames.CONTENT_TYPE, StringUtils.equals(mode, "form") ? "application/x-www-form-urlencoded" : StringUtils.equals(mode, "multipart") ? "multipart/form-data; boundary=b" : "application/octet-stream");
        StreamingServletRequest request = new StreamingServletRequest(line, headers, body, this.channel, false, null, 100);
        ByteBuf[] buffers = { ascii("bad"), ascii("queued"), ascii("last") };
        Throwable cleanup = error ? new AssertionError("queued release failed") : new IllegalStateException("queued release failed");
        AtomicInteger released = new AtomicInteger();

        try {
            DefaultHttpContent first = new DefaultHttpContent(buffers[0]);
            first.markBad("invalid body");

            assertTrue(body.offer(first));
            assertTrue(body.offer(new DefaultHttpContent(buffers[1]) {
                @Override
                public void release() {
                    super.release();
                    released.incrementAndGet();
                    rethrow(cleanup);
                }
            }));
            assertTrue(body.offer(new DefaultLastHttpContent(buffers[2])));
            HttpProtocolException failure = assertThrows(HttpProtocolException.class, () -> {
                if (StringUtils.equals(mode, "form")) {
                    request.getParameterMap();
                } else if (StringUtils.equals(mode, "multipart")) {
                    request.getFileUploads();
                } else if (StringUtils.equals(mode, "discard")) {
                    request.discardUnreadBody();
                } else {
                    request.getBody();
                }
            });
            assertEquals(400, failure.status().code());
            assertTrue(failure.getMessage().contains("invalid body"), failure.getMessage());
            assertArrayEquals(new Throwable[] { cleanup }, failure.getSuppressed());
            assertSame(failure, assertThrows(HttpProtocolException.class, request::getBody));
            assertSame(failure, assertThrows(HttpProtocolException.class, request::getParameterMap));
            assertSame(failure, assertThrows(HttpProtocolException.class, request::getFileUploads));
            assertTrue(body.isClosed());
            assertEquals(1, released.get());
            for (ByteBuf buffer : buffers)
                assertEquals(0, buffer.refCnt());
            request.release();
            request.release();
            assertEquals(1, released.get());
        } finally {
            body.close();
            for (ByteBuf buffer : buffers)
                if (buffer.refCnt() > 0) {
                    buffer.release();
                }
            line.release();
            headers.release();
        }
    }

    private static ByteBuf ascii(String value) {
        return ByteBuf.wrap(value.getBytes(StandardCharsets.US_ASCII));
    }

    private static void rethrow(Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        throw (RuntimeException) failure;
    }
}
