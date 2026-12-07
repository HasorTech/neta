/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketSendOrderingTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalCloseCannotOvertakeAcceptedCallbackMessage() throws Throwable {
        verify(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalSendCannotOvertakeAcceptedCallbackMessage() throws Throwable {
        verify(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void preparedMessageArrivingAfterCloseIsRejectedAndReleased() throws Throwable {
        verify(true, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentProducersDrainExactlyOnceBeforeClose() throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        NetManager manager = new NetManager();
        java.util.concurrent.ExecutorService writers = java.util.concurrent.Executors.newFixedThreadPool(4);
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        List<String> seen = new CopyOnWriteArrayList<>();
        CountDownLatch consumed = new CountDownLatch(257);

        try {
            manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/concurrent", null));
                ctx.addLastEncoder("owner", (context, src, dst) -> {
                    while (src.hasMore()) {
                        WebSocketMessage message = (WebSocketMessage) src.takeMessage();
                        try {
                            seen.add(message.type() == WebSocketOpcode.CLOSE ? "close" : message.content().getString(message.content().readerIndex(), message.content().readableBytes(), java.nio.charset.StandardCharsets.UTF_8));
                        } finally {
                            message.release();
                            consumed.countDown();
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            List<java.util.concurrent.Future<?>> sends = new java.util.ArrayList<>();
            for (int producer = 0; producer < 4; producer++) {
                final int id = producer;
                sends.add(writers.submit(() -> {
                    for (int index = 0; index < 64; index++) {
                        try {
                            session.get().sendText(id + ":" + index);
                        } catch (IOException failure) {
                            throw new AssertionError(failure);
                        }
                    }
                }));
            }

            for (java.util.concurrent.Future<?> sent : sends)
                sent.get(5, TimeUnit.SECONDS);
            session.get().close();

            assertTrue(consumed.await(3, TimeUnit.SECONDS));
            assertEquals(257, seen.size());
            assertEquals(257, new java.util.HashSet<>(seen).size());
            assertEquals("close", seen.get(256));

            for (int producer = 0; producer < 4; producer++) {
                int previous = -1;
                for (int index = 0; index < 64; index++) {
                    int position = seen.indexOf(producer + ":" + index);
                    assertTrue(position > previous, "per-producer ordering");
                    previous = position;
                }
            }
        } finally {
            writers.shutdownNow();
            assertTrue(writers.awaitTermination(3, TimeUnit.SECONDS));
            manager.shutdown();
        }
        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private void verify(boolean close, boolean late) throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        NetManager manager = new NetManager(config);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1), consumed = new CountDownLatch(2);
        AtomicReference<DefaultWebSocketSession> session = new AtomicReference<>();
        List<WebSocketOpcode> seen = new CopyOnWriteArrayList<>();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                session.set(new DefaultWebSocketSession(ctx, (NetChannel) ctx.getChannel(), 0, "/order", null));
                ctx.addLastEncoder("owner", (context, src, dst) -> {
                    while (src.hasMore()) {
                        WebSocketMessage message = (WebSocketMessage) src.takeMessage();
                        try {
                            seen.add(message.type());
                        } finally {
                            message.release();
                            consumed.countDown();
                        }
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLastDecoder("application", (context, src, dst) -> {
                    while (src.hasMore()) {
                        src.takeMessage();
                        session.get().sendText("first");
                    }
                    return ProtoStatus.Next;
                });
            }, VrtSoConfig.asServer());

            SoContextService service = (SoContextService) channel.getContext();
            service.submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retry) {
                    entered.countDown();
                    try {
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                    finishTask();
                }
            }, null);
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            channel.receiveData("first");

            if (late) {
                DefaultWebSocketSession endpoint = session.get();
                ByteBuf held = ByteBuf.wrap(new byte[] { 1, 2, 3 });
                try {
                    ByteBuf payload = new ByteBufProxy(held) {
                        @Override
                        public ByteBuf retain() {
                            ByteBuf retained = super.retain();

                            // replyPing has checked that the session is open but has not queued its frame.
                            assertDoesNotThrow(() -> endpoint.close(1000, "last"));
                            return retained;
                        }
                    };
                    IOException rejected = assertThrows(IOException.class, () -> endpoint.replyPing(payload));
                    assertTrue(rejected.getMessage().contains("dispatcher is unavailable or closed"));
                    assertEquals(1, held.refCnt(), "rejection releases only the session's reference");
                } finally {
                    held.release();
                }
            } else if (close) {
                session.get().close(1000, "last");
            } else {
                session.get().sendBinary(new byte[] { 1, 2, 3 });
            }

            release.countDown();

            assertTrue(consumed.await(3, TimeUnit.SECONDS));
            assertEquals(Arrays.asList(WebSocketOpcode.TEXT, close ? WebSocketOpcode.CLOSE : WebSocketOpcode.BINARY), seen);
        } finally {
            release.countDown();
            manager.shutdown();
        }
        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }
}
