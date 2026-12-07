/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketDrainRejectionTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedTextDrainClosesSessionAndReleasesQueuedFrame() throws Throwable {
        verify(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedBinaryDrainClosesSessionAndReleasesQueuedFrame() throws Throwable {
        verify(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pongPayloadRetainedBeforeDrainFailureIsReleasedWhenSendIsRejected() throws Throwable {
        verify(false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedPongDrainReleasesOnlyTheRetainedPayload() throws Throwable {
        verify(false, false, true);
    }

    private void verify(boolean binary) throws Throwable {
        verify(binary, false);
    }

    private void verify(boolean binary, boolean prepareBeforeFailure) throws Throwable {
        verify(binary, prepareBeforeFailure, false);
    }

    private void verify(boolean binary, boolean prepareBeforeFailure, boolean pong) throws Throwable {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        NetManager manager = new NetManager();
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        AtomicReference<Throwable> callbackFailure = new AtomicReference<>();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/rejected", null));
                ctx.addLastDecoder("send", (context, src, dst) -> {
                    if (src.hasMore()) {
                        src.takeMessage();

                        try {
                            if (prepareBeforeFailure) {
                                DefaultWebSocketSession endpoint = session.get();
                                ByteBuf held = ByteBuf.wrap(new byte[] { 1, 2, 3 });
                                try {
                                    ByteBuf borrowed = new ByteBufProxy(held) {
                                        @Override
                                        public ByteBuf retain() {
                                            ByteBuf retained = super.retain();
                                            // replyPing has passed its open check. Reject a different send before this one is queued.
                                            assertDoesNotThrow(() -> endpoint.sendText("rejected first"));
                                            return retained;
                                        }
                                    };
                                    IOException rejected = assertThrows(IOException.class, () -> endpoint.replyPing(borrowed));
                                    assertTrue(rejected.getMessage().contains("dispatcher is unavailable or closed"));
                                    assertEquals(1, held.refCnt(), "only the caller's payload reference survives");
                                } finally {
                                    held.release();
                                }
                            } else if (pong) {
                                ByteBuf payload = ByteBuf.wrap(new byte[] { 0, (byte) 255, 42 });
                                try {
                                    session.get().replyPing(payload);
                                    assertEquals(1, payload.refCnt());
                                    assertThrows(IOException.class, () -> session.get().replyPing(payload));
                                    assertEquals(1, payload.refCnt(), "closed-session rejection must not retain input");
                                } finally {
                                    payload.release();
                                }
                            } else if (binary) {
                                session.get().sendBinary(new byte[] { 1, 2, 3 });
                            } else {
                                session.get().sendText("unsent");
                            }

                        } catch (Throwable error) {
                            callbackFailure.set(error);
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            ((SoContextService) channel.getContext()).shutdown();

            channel.receiveData("send");

            assertNull(callbackFailure.get());
            assertEquals(allocations, metric.totalActiveAllocations(), "rejected task retained the unsent frame");
            assertEquals(bytes, metric.totalActiveBytes());
            assertFalse(session.get().isOpen());
            assertTrue(channel.isClose(), "unusable sending session left its transport open");
            try {
                session.get().sendText("after rejection");
                fail("failed session accepted another send");
            } catch (IOException expected) {
                assertEquals(allocations, metric.totalActiveAllocations());
            }
        } finally {
            manager.shutdown();
        }

        assertEquals(allocations, metric.totalActiveAllocations());
        assertEquals(bytes, metric.totalActiveBytes());
    }
}
