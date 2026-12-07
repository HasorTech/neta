/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.WebSocketFrame;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "mode={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class WebSocketSendOwnershipTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "normal" }, new Object[] { "closed" }, new Object[] { "queued-close" }, new Object[] { "rejected-task" }, new Object[] { "encoder-reuse-failure" });
    }

    private final String mode;

    public WebSocketSendOwnershipTest(String mode) {
        this.mode = mode;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeFrameIsReleasedWhetherAcceptedOrRejected() throws Throwable {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        NetManager manager = new NetManager(config);
        CountDownLatch workerEntered = new CountDownLatch(1), workerRelease = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        AtomicReference<WebSocketFrame> reused = new AtomicReference<>();
        AtomicReference<WebSocketFrame> original = new AtomicReference<>();
        AtomicInteger encoded = new AtomicInteger();
        CountDownLatch consumed = new CountDownLatch(1);

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/send", null));
                ctx.addLastEncoder("consume-frame", (context, src, dst) -> {
                    while (src.hasMore()) {
                        WebSocketMessage frame = (WebSocketMessage) src.takeMessage();
                        if (StringUtils.equals(mode, "encoder-reuse-failure")) {
                            assertSame(original.get().content(), frame.content(), "public close must acquire the seeded frame");
                            encoded.incrementAndGet();
                            frame.release();
                            WebSocketFrame next = WebSocketUtils.closeFrame(1000, "next-owner");
                            reused.set(next);
                            assertSame(original.get(), next, "control must recycle the actual frame instance");
                            throw new IllegalStateException("encoding failed after consuming the original frame");
                        }

                        try {
                            assertEquals(WebSocketOpcode.CLOSE, frame.type());
                            encoded.incrementAndGet();
                        } finally {
                            frame.release();
                            consumed.countDown();
                        }
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("send-close", (context, src, dst) -> {
                    while (src.hasMore()) {
                        src.takeMessage();
                        if (StringUtils.equals(mode, "encoder-reuse-failure")) {
                            WebSocketFrame frame = WebSocketUtils.closeFrame(1000, "verified");
                            // The next acquisition on this thread is the session's public close call.
                            original.set(frame);
                            frame.release();
                        }
                        session.get().close(1000, "verified");
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            channel.onClose(ignored -> closed.countDown());
            SoContextService service = (SoContextService) channel.getContext();
            if (StringUtils.equals(this.mode, "queued-close")) {
                service.submitSoTask(new DefaultSoTask() {
                    @Override
                    protected void doWork(int retry) {
                        workerEntered.countDown();
                        try {
                            if (!workerRelease.await(3, TimeUnit.SECONDS)) {
                                throw new AssertionError("worker gate expired");
                            }
                        } catch (InterruptedException error) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(error);
                        }
                        finishTask();
                    }
                }, null);
                assertTrue(workerEntered.await(3, TimeUnit.SECONDS));
            } else if (StringUtils.equals(this.mode, "rejected-task")) {
                service.shutdown();
            }

            if (StringUtils.equals(this.mode, "closed")) {
                channel.closeNow();
                session.get().close(1000, "verified");
            } else {
                channel.receiveData("close");
                if (StringUtils.equals(this.mode, "queued-close")) {
                    channel.closeNow();
                }
                workerRelease.countDown();
                if (StringUtils.equals(this.mode, "normal")) {
                    assertTrue(consumed.await(3, TimeUnit.SECONDS));
                    assertFalse(channel.isClose(), "sending CLOSE alone does not close transport");
                    channel.closeNow();
                }
                if (StringUtils.equals(this.mode, "normal") || StringUtils.equals(this.mode, "encoder-reuse-failure")) {
                    assertTrue(closed.await(3, TimeUnit.SECONDS));
                }
            }
        } finally {
            workerRelease.countDown();
            try {
                manager.shutdown();
            } finally {
                WebSocketFrame next = reused.get();
                if (next != null) {
                    try {
                        assertNotNull(next.content(), "failure released another owner's recycled frame");
                        assertEquals(1, next.content().refCnt());
                    } finally {
                        next.release();
                    }
                }
            }
        }

        assertEquals(StringUtils.equals(this.mode, "normal") || StringUtils.equals(this.mode, "encoder-reuse-failure") ? 1 : 0, encoded.get());
        assertEquals(allocations, metric.totalActiveAllocations(), "session retained a close-frame allocation");
        assertEquals(bytes, metric.totalActiveBytes(), "session retained close-frame bytes");
    }
}
