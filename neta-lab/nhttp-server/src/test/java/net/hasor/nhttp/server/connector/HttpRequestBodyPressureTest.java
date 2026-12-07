/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestBodyPressureTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { HttpVersion.HTTP_1_0 }, { HttpVersion.HTTP_1_1 }, { HttpVersion.HTTP_2_0 } });
    }

    private final HttpVersion version;

    public HttpRequestBodyPressureTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queueRejectionClosesAndReleasesPreviouslyQueuedBodyChunks() throws Exception {
        verifyRejection(BackpressureStrategy.FAST_FAIL);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsupportedHttp1ReadSuspensionRejectsInsteadOfBufferingWithoutABound() throws Exception {
        verifyRejection(BackpressureStrategy.limitedWait(100));
    }

    private void verifyRejection(BackpressureStrategy strategy) throws Exception {
        NetManager manager = new NetManager();
        AtomicReference<BodyChannel> body = new AtomicReference<>();
        RequestDispatchCallback callback = new RequestDispatchCallback() {
            @Override
            public void onHttpRequest(ProtoContext context, HttpRequest request, HttpHeaders headers, BodyChannel input, ResponseSink response, NetChannel channel, boolean secure) {
                body.set(input);
                headers.release();
                request.release();
            }

            @Override
            public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            }

            @Override
            public void onConnectionOpen(NetChannel channel) {
            }

            @Override
            public void onConnectionClose(NetChannel channel) {
            }
        };
        ServerConfig config = ServerConfig.builder().bodyQueueCapacity(1).backpressureStrategy(strategy).build();
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 }).retain();
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 }).retain();
        CountDownLatch released = new CountDownLatch(2);
        boolean transferred = false;

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), init -> init.addLastDecoder("body-handler", new HttpRequestHandler(false, config, callback)), VrtSoConfig.asServer());
            AtomicInteger responses = new AtomicInteger();
            AtomicReference<Integer> status = new AtomicReference<>();
            CountDownLatch sent = new CountDownLatch(1);
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof HttpResponse response) {
                    responses.incrementAndGet();
                    status.set(response.status().code());
                    sent.countDown();
                }
            });

            DefaultHttpRequest request = new DefaultHttpRequest(this.version, HttpMethod.POST, "/body");
            request.streamId(this.version.majorVersion() >= 2 ? 3 : -1);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "2");
            transferred = true;
            channel.receiveData(request, headers, new DefaultHttpContent(first) {
                @Override
                public void release() {
                    super.release();
                    released.countDown();
                }
            }, new DefaultLastHttpContent(second) {
                @Override
                public void release() {
                    super.release();
                    released.countDown();
                }
            });

            assertTrue(sent.await(3, TimeUnit.SECONDS));
            assertTrue(released.await(3, TimeUnit.SECONDS), "request content was not released");
            assertEquals(Integer.valueOf(503), status.get());
            assertEquals(1, responses.get());

            // Keep a reference so the wrapper cannot be recycled into the rejection response.
            assertEquals(1, first.refCnt(), "the request still owns queued data");
            assertEquals(1, second.refCnt());
            assertArrayEquals(new byte[] { 1 }, first.asByteArray());
            assertArrayEquals(new byte[] { 2 }, second.asByteArray());

            HttpProtocolException failure = assertThrows(HttpProtocolException.class, () -> body.get().read(0, TimeUnit.MILLISECONDS));
            assertEquals(503, failure.statusCode());
            if (this.version.majorVersion() >= 2) {
                assertFalse(channel.isClose());
            } else {
                assertTrue(channel.isClose());
                channel.close().get(3, TimeUnit.SECONDS);
            }
        } finally {
            try {
                if (body.get() != null) {
                    body.get().close();
                }
            } finally {
                try {
                    manager.shutdown();
                } finally {
                    if (!transferred) {
                        first.release();
                        second.release();
                    }
                    first.release();
                    second.release();
                }
            }
        }
    }
}
