/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvData;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.LineBasedFrameHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class TcpReadBackpressureTest {
    @Test
    public void readsUntilFullAndResumesWhenOneSlotOpens() throws Exception {
        try (Endpoint endpoint = new Endpoint(2)) {
            endpoint.sendAndAwaitRead(1);
            assertFalse(endpoint.channel.isReadBackpressured());

            endpoint.sendAndAwaitRead(2);
            assertTrue(endpoint.channel.isReadBackpressured());

            endpoint.peer.getOutputStream().write(3);
            assertNull(endpoint.reads.poll(150, TimeUnit.MILLISECONDS));
            assertEquals(2, endpoint.channel.getRcvBytes());

            endpoint.take(1);
            endpoint.awaitRead(3);
            assertTrue(endpoint.channel.isReadBackpressured());

            endpoint.take(2);
            endpoint.take(3);
            assertFalse(endpoint.channel.isReadBackpressured());
            endpoint.assertHealthy();
        }
    }

    @Test
    public void fullQueuesPropagateBackpressureToTcpAndDrainInOrder() throws Exception {
        try (Endpoint endpoint = new Endpoint(1, null, true)) {
            endpoint.sendAndAwaitRead(1);
            assertFalse(endpoint.channel.isReadBackpressured());

            endpoint.peer.getOutputStream().write(new byte[] { 2, 3, 4 });
            endpoint.awaitReadPause(3);

            synchronized (endpoint.channel) {
                endpoint.take(1);
            }
            assertNotNull(endpoint.reads.poll(3, TimeUnit.SECONDS), "receive failed: " + endpoint.errors);
            endpoint.peer.getOutputStream().write(5);
            endpoint.awaitReadPause(4);

            endpoint.take(2);
            for (int value = 3; value <= 5; value++) {
                assertNotNull(endpoint.reads.poll(3, TimeUnit.SECONDS), "receive failed: " + endpoint.errors);
                endpoint.take(value);
            }
            assertFalse(endpoint.channel.isReadBackpressured());
            endpoint.assertHealthy();
        }
    }

    @Test
    public void partialFrameKeepsReadingWhileTheEntranceHasRoom() throws Exception {
        ProtoConfig entrance = new ProtoConfig();
        entrance.setRcvSlotSize(2);
        ProtoInitializer decoder = build -> build.addLastDecoder("lines", entrance, new LineBasedFrameHandler(1024, true));
        try (Endpoint endpoint = new Endpoint(1, null, false, decoder)) {
            endpoint.peer.getOutputStream().write('a');
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (endpoint.channel.getRcvBytes() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(1, endpoint.channel.getRcvBytes());
            assertFalse(endpoint.channel.isReadBackpressured());

            endpoint.peer.getOutputStream().write('\n');
            endpoint.awaitRead(2);
            assertFalse(endpoint.channel.isReadBackpressured());
            endpoint.take('a');
            endpoint.assertHealthy();
        }
    }

    @Test
    public void takingInputCannotReuseTheSwapWhileItsCallbackIsCopying() throws Exception {
        GatedAllocator allocator = new GatedAllocator();
        try (Endpoint endpoint = new Endpoint(2, allocator, false)) {
            endpoint.sendAndAwaitRead(1);
            allocator.armed.set(true);
            endpoint.peer.getOutputStream().write(2);
            try {
                assertTrue(allocator.copying.await(3, TimeUnit.SECONDS));
                endpoint.take(1);
                endpoint.peer.getOutputStream().write(3);
                assertNull(endpoint.reads.poll(150, TimeUnit.MILLISECONDS));
            } finally {
                allocator.resume.countDown();
            }
            endpoint.awaitRead(2);
            endpoint.awaitRead(3);
            endpoint.take(2);
            endpoint.take(3);
            endpoint.assertHealthy();
        } finally {
            allocator.resume.countDown();
        }
    }

    @Test
    public void peerEofFollowsInputDrainedFromTheBackpressuredQueue() throws Exception {
        try (Endpoint endpoint = new Endpoint(1)) {
            endpoint.sendAndAwaitRead(1);
            endpoint.peer.shutdownOutput();
            assertFalse(endpoint.eof.await(150, TimeUnit.MILLISECONDS));

            endpoint.take(1);
            assertTrue(endpoint.eof.await(3, TimeUnit.SECONDS));
            endpoint.assertHealthy();
        }
    }

    @Test
    public void closingReleasesQueuedInput() throws Exception {
        try (Endpoint endpoint = new Endpoint(1)) {
            endpoint.sendAndAwaitRead(1);

            endpoint.channel.closeNow();

            assertFalse(endpoint.channel.isReadBackpressured());
            assertEquals(0, endpoint.pending.refCnt());
            assertNull(endpoint.input.takeMessage());
            assertEquals(-1, endpoint.peer.getInputStream().read());
        }
    }

    @Test
    public void localInputShutdownDrainsBacklogAndKeepsOutputOpen() throws Exception {
        try (Endpoint endpoint = new Endpoint(1)) {
            endpoint.sendAndAwaitRead(1);
            endpoint.channel.shutdownInput().get(3, TimeUnit.SECONDS);

            assertTrue(endpoint.eof.await(3, TimeUnit.SECONDS));
            assertEquals(1, endpoint.finalByte);
            assertTrue(endpoint.channel.isInputClosed());
            assertFalse(endpoint.channel.isOutputClosed());
            endpoint.channel.sendData(ByteBuf.wrap(new byte[] { 23 })).get(3, TimeUnit.SECONDS);
            assertEquals(23, endpoint.peer.getInputStream().read());
            endpoint.assertHealthy();
        }
    }

    private static final class Endpoint implements AutoCloseable {
        private final NetManager               manager;
        private final ServerSocket             server        = new ServerSocket();
        private final BlockingQueue<Long>      reads         = new LinkedBlockingQueue<>();
        private final BlockingQueue<Throwable> errors        = new LinkedBlockingQueue<>();
        private final CountDownLatch           eof           = new CountDownLatch(1);
        private final AtomicInteger            receivePasses = new AtomicInteger();
        private final TcpChannel               channel;
        private final Socket                   peer;
        private       ProtoRcvData<ByteBuf>    input;
        private       ByteBuf                  pending;
        private       int                      finalByte     = -1;

        private Endpoint(int slots) throws Exception {
            this(slots, null, false);
        }

        private Endpoint(int slots, GatedAllocator allocator, boolean realtimeRouting) throws Exception {
            this(slots, allocator, realtimeRouting, null);
        }

        private Endpoint(int slots, GatedAllocator allocator, boolean realtimeRouting, ProtoInitializer decoder) throws Exception {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(2);
            if (allocator != null) {
                config.setBufAllocator(allocator);
            }
            this.manager = new NetManager(config);
            this.server.bind(new InetSocketAddress("127.0.0.1", 0));
            this.server.setSoTimeout(3000);

            ProtoConfig inputConfig = new ProtoConfig();
            inputConfig.setRcvSlotSize(slots);
            class Receiver implements ProtoHandler<ByteBuf, Object> {
                private boolean inputClosing;
                private long    reportedBytes;

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent close) {
                        close.defer();
                        this.inputClosing = true;
                        return false;
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) throws Throwable {
                    if (this.inputClosing) {
                        ByteBuf last = src.takeMessage();
                        if (last != null) {
                            try {
                                finalByte = last.asByteArray()[0];
                            } finally {
                                last.release();
                            }
                        }
                        eof.countDown();
                        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                        return ProtoStatus.Next;
                    }

                    long received = ((NetChannel) context.getChannel()).getRcvBytes();
                    if (src.hasMore() && (realtimeRouting || received > this.reportedBytes)) {
                        this.reportedBytes = received;
                        pending = src.peekMessage();

                        if (realtimeRouting) {
                            src.drainToQueue("received", -1);
                            input = src.queueView("received");
                        } else {
                            input = src;
                        }
                        reads.add(received);
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                    errors.add(error);
                    return ProtoStatus.Next;
                }
            }
            ProtoInitializer receiver = build -> build.addLastDecoder("receive", inputConfig, new Receiver());

            ProtoInitializer pipeline = build -> {
                if (decoder != null) {
                    decoder.config(build);
                }
                receiver.config(build);
            };
            if (realtimeRouting) {
                ProtoHandler<ByteBuf, ByteBuf> forward = (context, src, dst) -> {
                    this.receivePasses.incrementAndGet();
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                };
                pipeline = ctx -> ctx.<ByteBuf, ByteBuf>withConfig(inputConfig).nextDecoder("forward", forward).nextRouteAsRealtime("route", //
                        (context, src, dst) -> src.hasMore() ? "receive" : null, //
                        branches -> branches.branchByInitializer("receive", receiver));
            }
            TcpSoConfig transport = TcpProvider.newConfig();
            transport.setSwapRcvBuf(1);
            this.channel = (TcpChannel) this.manager.connectAsync(this.server.getLocalSocketAddress(), pipeline, transport).get(3, TimeUnit.SECONDS);
            this.peer = this.server.accept();
            this.peer.setSoTimeout(3000);
        }

        private void sendAndAwaitRead(int value) throws Exception {
            this.peer.getOutputStream().write(value);
            this.awaitRead(value);
        }

        private void awaitRead(long bytes) throws InterruptedException {
            assertEquals(Long.valueOf(bytes), this.reads.poll(3, TimeUnit.SECONDS), "receive failed: " + this.errors);
        }

        private void awaitReadPause(long bytes) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                if (this.channel.getRcvBytes() >= bytes && this.channel.isReadBackpressured()) {
                    break;
                }
                Thread.sleep(1);
            }

            assertTrue(this.channel.isReadBackpressured());
            int passes = this.receivePasses.get();
            assertNull(this.reads.poll(150, TimeUnit.MILLISECONDS));
            assertEquals(bytes, this.channel.getRcvBytes());
            assertEquals(passes, this.receivePasses.get(), "the full pipeline kept retrying without a slot notification");
        }

        private void take(int expected) {
            ByteBuf buffer = this.input.takeMessage();
            assertNotNull(buffer);
            try {
                assertArrayEquals(new byte[] { (byte) expected }, buffer.asByteArray());
            } finally {
                buffer.release();
            }
        }

        private void assertHealthy() {
            assertTrue(this.errors.isEmpty(), "receive failures: " + this.errors);
        }

        @Override
        public void close() throws Exception {
            this.channel.closeNow();
            this.peer.close();
            this.server.close();
            this.manager.shutdown();
        }
    }

    private static final class GatedAllocator extends BasicByteBufAllocator {
        final AtomicBoolean  armed   = new AtomicBoolean();
        final CountDownLatch copying = new CountDownLatch(1);
        final CountDownLatch resume  = new CountDownLatch(1);

        private GatedAllocator() {
            super(false, 4096, 4096);
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBuffer.allocateDirect(capacity);
        }

        @Override
        public boolean isDirect() {
            return true;
        }

        @Override
        public ByteBuf buffer(int capacity) {
            if (this.armed.compareAndSet(true, false)) {
                this.copying.countDown();
                try {
                    assertTrue(this.resume.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                }
            }
            return super.buffer(capacity);
        }
    }
}
