/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.StringView;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.internal.InternalBodyChannel;
import net.hasor.nhttp.server.internal.RequestContext;
import net.hasor.nhttp.server.internal.RequestManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class RequestManagerQueuedShutdownTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { HttpVersion.HTTP_1_0 }, { HttpVersion.HTTP_1_1 }, { HttpVersion.HTTP_2_0 } });
    }

    private final HttpVersion version;

    public RequestManagerQueuedShutdownTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void expiredShutdownCancelsWorkBeforeItReachesTheHandler() throws Exception {
        verifyCancellation(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interruptedShutdownCancelsWorkWithoutInterruptingBorrowedWorkers() throws Exception {
        verifyCancellation(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedConnectionCancelsWorkBeforeItReachesTheHandler() throws Exception {
        verifyCancellation(false, true);
    }

    private void verifyCancellation(boolean interrupt, boolean close) throws Exception {
        verifyCancellation(interrupt, close, false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownContinuesAfterQueuedBodyCleanupFailure() throws Exception {
        verifyCancellation(false, false, true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeContinuesAfterQueuedBodyCleanupFailure() throws Exception {
        verifyCancellation(false, true, true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownContinuesAfterQueuedMetadataCleanupFailure() throws Exception {
        verifyCancellation(false, false, false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeContinuesAfterQueuedMetadataCleanupFailure() throws Exception {
        verifyCancellation(false, true, false, true);
    }

    private void verifyCancellation(boolean interrupt, boolean close, boolean failBody, boolean failMetadata) throws Exception {
        NetManager network = new NetManager();
        ExecutorService workers = Executors.newSingleThreadExecutor();
        ExecutorService stopper = Executors.newSingleThreadExecutor();
        CountDownLatch occupied = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger handled = new AtomicInteger();
        RequestManager manager = new RequestManager(ServerConfig.builder().executor(workers).build(), ctx -> {
            handled.incrementAndGet();
            ctx.httpRequest.release();
            ctx.httpHeaders.release();
        });
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        ByteBuf header = ByteBuf.wrap(new byte[] { 'o', 'k' });
        ByteBuf followingPayload = ByteBuf.wrap(new byte[] { 4, 5, 6 });

        try {
            Future<Boolean> blocker = workers.submit(() -> {
                occupied.countDown();
                return release.await(5, TimeUnit.SECONDS);
            });
            assertTrue(occupied.await(3, TimeUnit.SECONDS));

            AtomicReference<ProtoContext> captured = new AtomicReference<>();
            NetChannel channel = network.connectSync(new VrtSocketAddress(1), init -> init.addLastDecoder("capture", new ProtoHandler<Object, Object>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    captured.set(context);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    return ProtoStatus.Next;
                }
            }), VrtSoConfig.asServer());
            InternalBodyChannel body = new InternalBodyChannel(1, BackpressureStrategy.FAST_FAIL, channel);
            assertTrue(body.offer(new DefaultLastHttpContent(payload) {
                @Override
                public void release() {
                    super.release();
                    if (failBody) {
                        throw new IllegalStateException("injected body release failure");
                    }
                }
            }));

            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.addHeader("X-Owned", StringView.request(header, 0, 2));
            header.release();
            DefaultHttpRequest line = new DefaultHttpRequest(version, HttpMethod.POST, "/queued") {
                @Override
                public void release() {
                    super.release();
                    if (failMetadata) {
                        throw new IllegalStateException("injected request line release failure");
                    }
                }
            };
            RequestContext request = new RequestContext(line, headers, body, new HttpResponseSink(captured.get(), version, -1, ResponseOutputLimits.DEFAULT), channel, captured.get(), false);
            assertTrue(manager.tryDispatch(request));

            InternalBodyChannel followingBody = new InternalBodyChannel(1, BackpressureStrategy.FAST_FAIL, channel);
            assertTrue(followingBody.offer(new DefaultLastHttpContent(followingPayload)));
            RequestContext following = new RequestContext(new DefaultHttpRequest(version, HttpMethod.POST, "/following"), new DefaultHttpHeaders(), followingBody, new HttpResponseSink(captured.get(), version, -1, ResponseOutputLimits.DEFAULT), channel, captured.get(), false);
            assertTrue(manager.tryDispatch(following));
            assertEquals(2, manager.getActiveCount());

            if (close) {
                channel.closeNow();
                channel.close().get(3, TimeUnit.SECONDS);
            } else {
                assertEquals(interrupt, stopper.submit(() -> {
                    if (interrupt) {
                        Thread.currentThread().interrupt();
                    }
                    manager.shutdown(interrupt ? 5000 : 0);
                    return Thread.currentThread().isInterrupted();
                }).get(3, TimeUnit.SECONDS));
            }
            try {
                assertEquals(0, payload.refCnt(), "cancelled tasks must release their body before workers resume");
                assertEquals(0, header.refCnt(), "no application owns the unstarted headers");
                assertEquals(0, followingPayload.refCnt(), "queued successors must also be cancelled");
                assertEquals(0, manager.getActiveCount());
            } finally {
                release.countDown();
            }

            assertTrue(blocker.get(3, TimeUnit.SECONDS), "request shutdown must not interrupt unrelated work");
            assertEquals("usable", workers.submit(() -> "usable").get(3, TimeUnit.SECONDS));
            assertEquals(0, handled.get(), "a queued task must not enter a stopped application");
            manager.releaseSlot(request);
            manager.releaseSlot(request);
            manager.releaseSlot(following);

            assertEquals(0, manager.getActiveCount(), "late completion must not release a second slot");
            assertEquals(0, payload.refCnt());
            assertEquals(0, header.refCnt());
            channel.closeNow();
            channel.close().get(3, TimeUnit.SECONDS);

            assertEquals(0, manager.getActiveCount(), "connection closure after cancellation must be idempotent");
            assertEquals(0, followingPayload.refCnt());
        } finally {
            release.countDown();
            workers.shutdown();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            network.shutdown();
            manager.shutdown(100);
            stopper.shutdownNow();
            assertTrue(stopper.awaitTermination(3, TimeUnit.SECONDS));
            if (payload.refCnt() > 0) {
                payload.release();
            }
            if (header.refCnt() > 0) {
                header.release();
            }
            if (followingPayload.refCnt() > 0) {
                followingPayload.release();
            }
        }
    }
}
