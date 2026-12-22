/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class TcpHalfClosureTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void halfCloseFromOnActiveWaitsForAllActivationCallbacks() throws Exception {
        for (boolean input : new boolean[] { true, false }) {
            NetManager manager = new NetManager();
            CountDownLatch requested = new CountDownLatch(1);
            CountDownLatch finishActivation = new CountDownLatch(1);
            CountDownLatch closedDirection = new CountDownLatch(1);
            AtomicReference<Future<NetChannel>> shutdown = new AtomicReference<>();
            List<String> order = new CopyOnWriteArrayList<>();

            try (ServerSocket listener = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
                listener.setSoTimeout(3000);
                Future<? extends NetChannel> connected = manager.connectAsync(listener.getLocalSocketAddress(), ctx -> {
                    ctx.addLast("requester", new ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf>() {
                        @Override
                        public void onActive(ProtoContext context) throws InterruptedException {
                            NetChannel channel = (NetChannel) context.getChannel();
                            shutdown.set(input ? channel.shutdownInput() : channel.shutdownOutput());
                            requested.countDown();
                            assertTrue(finishActivation.await(3, TimeUnit.SECONDS));
                            order.add("requester-active");
                        }

                        @Override
                        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                            if (event.getData() instanceof SoInputCloseEvent || event.getData() instanceof SoOutputCloseEvent) {
                                order.add("direction-closed");
                                closedDirection.countDown();
                            }
                            return true;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                            while (rcvUp.hasMore() && rcvDown.hasSlot())
                                rcvDown.offerMessage(rcvUp.takeMessage());
                            while (sndUp.hasMore() && sndDown.hasSlot())
                                sndDown.offerMessage(sndUp.takeMessage());

                            return ProtoStatus.Next;
                        }
                    });
                    ctx.addLast("observer", new ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf>() {
                        @Override
                        public void onActive(ProtoContext context) {
                            order.add("observer-active");
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                            while (rcvUp.hasMore() && rcvDown.hasSlot())
                                rcvDown.offerMessage(rcvUp.takeMessage());
                            while (sndUp.hasMore() && sndDown.hasSlot())
                                sndDown.offerMessage(sndUp.takeMessage());

                            return ProtoStatus.Next;
                        }
                    });
                }, TcpProvider.newConfig());
                try (Socket peer = listener.accept()) {
                    assertTrue(requested.await(3, TimeUnit.SECONDS));
                    assertFalse(closedDirection.await(100, TimeUnit.MILLISECONDS), "Shutdown overtook activation");
                    finishActivation.countDown();
                    NetChannel channel = connected.get(3, TimeUnit.SECONDS);
                    shutdown.get().get(3, TimeUnit.SECONDS);

                    assertTrue(closedDirection.await(3, TimeUnit.SECONDS));
                    assertEquals(List.of("requester-active", "observer-active", "direction-closed"), order);
                    assertHalfClosed(channel, input);
                    channel.closeNow();
                }
            } finally {
                finishActivation.countDown();
                manager.shutdown();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void remoteInputEndKeepsOutputOpenUntilBothDirectionsFinish() throws Throwable {
        try (Fixture f = new Fixture(false)) {
            f.peer.getOutputStream().write(7);
            f.peer.shutdownOutput();

            assertEquals(Integer.valueOf(7), f.received.poll(3, TimeUnit.SECONDS));
            assertTrue(f.inputEvent.await(3, TimeUnit.SECONDS));
            assertHalfClosed(f.channel, true);
            f.channel.notifyInputClosed();
            assertEquals(1, f.inputEvents.get());
            f.channel.sendData(ByteBuf.wrap(new byte[] { 8, 9 })).get(3, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 8, 9 }, f.peer.getInputStream().readNBytes(2));
            f.channel.shutdownOutput().get(3, TimeUnit.SECONDS);
            assertEquals(-1, f.peer.getInputStream().read());
            f.closed.get(3, TimeUnit.SECONDS);

            assertEquals(1, f.outputEvents.get());
            assertFalse(f.channel.isHalfClosed());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputShutdownFlushesAcceptedBytesAndStillReceives() throws Exception {
        try (Fixture f = new Fixture(false)) {
            byte[] bytes = new byte[256 * 1024];
            for (int i = 0; i < bytes.length; i++)
                bytes[i] = (byte) i;
            Future<?> send = f.channel.sendData(ByteBuf.wrap(bytes));
            Future<NetChannel> shutdown = f.channel.shutdownOutput();
            assertSame(shutdown, f.channel.shutdownOutput());
            assertFalse(f.channel.isWritable());
            assertInstanceOf(SoCloseException.class, f.channel.sendData(new byte[] { 99 }).getCause());
            assertArrayEquals(bytes, f.peer.getInputStream().readAllBytes());
            send.get(3, TimeUnit.SECONDS);
            shutdown.get(3, TimeUnit.SECONDS);
            assertHalfClosed(f.channel, false);
            f.peer.getOutputStream().write(42);
            assertEquals(Integer.valueOf(42), f.received.poll(3, TimeUnit.SECONDS));
            f.peer.shutdownOutput();
            f.closed.get(3, TimeUnit.SECONDS);

            assertEquals(1, f.outputEvents.get());
            assertEquals(1, f.inputEvents.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseFailsPendingOutputShutdownAndReleasesQueuedInput() throws Exception {
        try (Fixture f = new Fixture(true)) {
            ByteBuf pending = ByteBuf.wrap(new byte[128]);
            f.channel.sendData(pending);
            Future<NetChannel> shutdown = f.channel.shutdownOutput();
            assertFalse(shutdown.isDone());
            f.channel.closeNow();
            f.closed.get(3, TimeUnit.SECONDS);

            assertTrue(shutdown.isDone());
            assertInstanceOf(SoCloseException.class, shutdown.getCause());
            assertEquals(0, pending.refCnt());
            assertEquals(0, f.outputEvents.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentInputShutdownHasOneCompletionAndKeepsOutputUsable() throws Exception {
        try (Fixture f = new Fixture(false)) {
            List<Future<NetChannel>> futures = new CopyOnWriteArrayList<>();
            CompletableFuture<?>[] callers = new CompletableFuture<?>[16];

            for (int i = 0; i < callers.length; i++) {
                callers[i] = CompletableFuture.runAsync(() -> futures.add(f.channel.shutdownInput()));
            }
            CompletableFuture.allOf(callers).get(3, TimeUnit.SECONDS);
            Future<NetChannel> first = futures.get(0);
            for (Future<NetChannel> future : futures)
                assertSame(first, future);
            first.get(3, TimeUnit.SECONDS);

            assertEquals(1, f.inputEvents.get());
            assertEquals(0, f.outputEvents.get());
            assertEquals(0, f.farewells.get());
            assertHalfClosed(f.channel, true);
            f.channel.sendData(ByteBuf.wrap(new byte[] { 61 })).get(3, TimeUnit.SECONDS);
            assertEquals(61, f.peer.getInputStream().read());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localShutdownInEitherOrderClosesAfterBothDirectionsFinish() throws Exception {
        for (boolean inputFirst : new boolean[] { true, false }) {
            try (Fixture f = new Fixture(false)) {
                Future<?> first = inputFirst ? f.channel.shutdownInput() : f.channel.shutdownOutput();
                first.get(3, TimeUnit.SECONDS);
                assertHalfClosed(f.channel, inputFirst);
                if (inputFirst) {
                    f.channel.sendData(ByteBuf.wrap(new byte[] { 62 })).get(3, TimeUnit.SECONDS);
                    assertEquals(62, f.peer.getInputStream().read());
                } else {
                    assertEquals(-1, f.peer.getInputStream().read());
                    f.peer.getOutputStream().write(63);
                    assertEquals(Integer.valueOf(63), f.received.poll(3, TimeUnit.SECONDS));
                }
                Future<?> second = inputFirst ? f.channel.shutdownOutput() : f.channel.shutdownInput();
                second.get(3, TimeUnit.SECONDS);
                f.closed.get(3, TimeUnit.SECONDS);

                assertTrue(f.channel.isInputClosed());
                assertTrue(f.channel.isOutputClosed());
                assertFalse(f.channel.isHalfClosed());
                assertEquals(1, f.inputEvents.get());
                assertEquals(1, f.outputEvents.get());
                assertEquals(1, f.farewells.get());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentOutputShutdownHasOneFarewellAndOneCompletion() throws Exception {
        try (Fixture f = new Fixture(false)) {
            List<Future<NetChannel>> futures = new CopyOnWriteArrayList<>();
            CompletableFuture<?>[] callers = new CompletableFuture<?>[16];

            for (int i = 0; i < callers.length; i++) {
                callers[i] = CompletableFuture.runAsync(() -> futures.add(f.channel.shutdownOutput()));
            }
            CompletableFuture.allOf(callers).get(3, TimeUnit.SECONDS);
            Future<NetChannel> first = futures.get(0);
            for (Future<NetChannel> future : futures)
                assertSame(first, future);
            first.get(3, TimeUnit.SECONDS);

            assertEquals(1, f.farewells.get());
            assertEquals(1, f.outputEvents.get());
            assertHalfClosed(f.channel, false);
            f.channel.close().get(3, TimeUnit.SECONDS);

            assertEquals(1, f.farewells.get());
            assertEquals(1, f.outputEvents.get());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputEventMayCloseTheChannelWithoutFailingTheCompletedShutdown() throws Exception {
        for (boolean graceful : new boolean[] { false, true }) {
            try (Fixture f = new Fixture(false)) {
                f.closeOnOutputEvent = true;
                f.gracefulEventClose = graceful;
                f.channel.shutdownOutput().get(3, TimeUnit.SECONDS);
                f.closed.get(3, TimeUnit.SECONDS);
                assertEquals(1, f.outputEvents.get());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void encoderFailureFailsShutdownWithTheOriginalCause() throws Exception {
        try (Fixture f = new Fixture(true)) {
            ByteBuf pending = ByteBuf.wrap(new byte[128]);
            f.channel.sendData(pending);
            IllegalStateException failure = new IllegalStateException("cannot finish output");
            f.outputFailure = failure;
            Future<NetChannel> shutdown = f.channel.shutdownOutput();
            f.closed.get(3, TimeUnit.SECONDS);

            assertSame(failure, shutdown.getCause());
            assertEquals(0, pending.refCnt());
            f.channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertTrue(f.errors.contains(failure), f.errors.toString());
            f.errors.clear();
        }
    }

    @Test
    public void resetAfterFullCloseFinishesPeerDrain() throws Exception {
        try (Fixture f = new Fixture(false)) {
            f.channel.sendData(ByteBuf.wrap(new byte[] { 42 })).get(3, TimeUnit.SECONDS);
            Future<NetChannel> closed = f.channel.close();
            assertEquals(42, f.peer.getInputStream().read());
            assertEquals(-1, f.peer.getInputStream().read());

            // The peer resets instead of replying to our FIN with its own FIN.
            f.peer.setSoLinger(true, 0);
            f.peer.close();
            closed.get(3, TimeUnit.SECONDS);
            assertEquals(1, f.outputEvents.get());
            assertEquals(0, f.inputEvents.get());
            f.channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertTrue(f.errors.isEmpty(), f.errors.toString());
        }
    }

    @Test
    public void resetAfterOutputShutdownStillFailsOpenInput() throws Exception {
        try (Fixture f = new Fixture(false)) {
            f.channel.shutdownOutput().get(3, TimeUnit.SECONDS);
            assertEquals(-1, f.peer.getInputStream().read());
            assertHalfClosed(f.channel, false);

            f.peer.setSoLinger(true, 0);
            f.peer.close();
            f.closed.get(3, TimeUnit.SECONDS);
            f.channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(1, f.errors.size(), f.errors.toString());
            assertInstanceOf(SoRcvException.class, f.errors.get(0));
            f.errors.clear();
        }
    }

    private static void assertHalfClosed(NetChannel channel, boolean input) {
        assertFalse(channel.isClose());
        assertTrue(channel.isHalfClosed());
        assertEquals(input, channel.isInputClosed());
        assertEquals(!input, channel.isOutputClosed());
        SoContext context = channel.getContext();
        long id = channel.getChannelId();
        assertTrue(context.isHalfClosed(id));
        assertEquals(input, context.isInputClosed(id));
        assertEquals(!input, context.isOutputClosed(id));
    }

    private static final class Fixture implements AutoCloseable {
        private final NetManager             manager  = new NetManager();
        private final ServerSocket           listener = new ServerSocket();
        private final BlockingQueue<Integer> received = new LinkedBlockingQueue<>();
        private final List<Throwable>        errors   = new CopyOnWriteArrayList<>();

        private final CountDownLatch          inputEvent   = new CountDownLatch(1);
        private final AtomicInteger           inputEvents  = new AtomicInteger();
        private final AtomicInteger           outputEvents = new AtomicInteger();
        private final AtomicInteger           farewells    = new AtomicInteger();
        private final CompletableFuture<Void> closed       = new CompletableFuture<>();

        private volatile boolean          closeOnOutputEvent;
        private          boolean          gracefulEventClose;
        private volatile RuntimeException outputFailure;

        private final NetChannel channel;
        private final Socket     peer;

        private Fixture(boolean blockOutput) throws Exception {
            this.listener.bind(new InetSocketAddress("127.0.0.1", 0));
            this.listener.setSoTimeout(3000);
            this.channel = this.manager.connectAsync(this.listener.getLocalSocketAddress(), ctx -> {
                ctx.addLast("application", new ProtoDuplex<ByteBuf, Object, ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                        if (isRcv) {
                            while (rcvUp.hasMore()) {
                                ByteBuf bytes = rcvUp.takeMessage();
                                try {
                                    for (byte value : bytes.asByteArray())
                                        received.add(value & 255);
                                } finally {
                                    bytes.release();
                                }
                            }
                        } else if (outputFailure != null) {
                            throw outputFailure;
                        } else if (!blockOutput) {
                            while (sndUp.hasMore() && sndDown.hasSlot())
                                sndDown.offerMessage(sndUp.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                        if (event.getData() instanceof SoInputCloseEvent) {
                            assertTrue(isRcv);
                            assertTrue(context.getChannel().isInputClosed());
                            inputEvents.incrementAndGet();
                            inputEvent.countDown();
                        } else if (event.getData() instanceof SoOutputCloseEvent) {
                            assertFalse(isRcv);
                            assertTrue(context.getChannel().isOutputClosed());
                            outputEvents.incrementAndGet();
                            if (closeOnOutputEvent) {
                                if (gracefulEventClose) {
                                    context.getChannel().close();
                                } else {
                                    context.getChannel().closeNow();
                                }
                            }
                        } else if (event.getData() == SoCloseEvent.INSTANCE) {
                            farewells.incrementAndGet();
                        }
                        return true;
                    }
                });
                ctx.getChannel().onClose(ignored -> this.closed.complete(null));
                ctx.getChannel().subscribe(data -> !data.isSuccess(), data -> this.errors.add(data.getError()));
            }, TcpProvider.newConfig()).get(3, TimeUnit.SECONDS);
            this.peer = this.listener.accept();
            this.peer.setSoTimeout(3000);
        }

        @Override
        public void close() throws Exception {
            this.channel.closeNow();
            this.peer.close();
            this.listener.close();
            this.manager.shutdown();
            assertTrue(this.errors.isEmpty(), this.errors.toString());
        }
    }
}
