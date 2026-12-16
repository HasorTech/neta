/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.net.SocketAddress;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelHalfClosureCapabilityTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulClosePublishesOutputEndAfterTransportClosure() throws Throwable {
        for (boolean halfClosureSupported : new boolean[] { false, true }) {
            try (Fixture f = new Fixture(halfClosureSupported, halfClosureSupported)) {
                f.send(91);
                f.channel.close().get(3, TimeUnit.SECONDS);

                assertEquals(List.of(true), f.outputClosedAtEvent);
                assertEquals(1, f.transport.closes.get());
                assertEquals(1, f.outputEvents.get());
                assertTrue(f.channel.isInputClosed());
                assertTrue(f.channel.isOutputClosed());
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void inputEndWaitsForTransportCompletionAndDeliversAdmittedDataFirst() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            Future<Void> transport = new BasicFuture<>();
            f.transport.pendingInput = transport;
            Future<?> shutdown = f.channel.shutdownInput();
            assertSame(shutdown, f.channel.shutdownInput());
            assertFalse(f.channel.isInputClosed());
            assertFalse(f.context.isInputClosed(f.channel.getChannelId()));
            assertFalse(f.channel.isHalfClosed());
            assertFalse(f.transport.isInputShutdown());
            assertFalse(shutdown.isDone());
            assertEquals(0, f.inputEvents.get());

            // This callback was admitted before shutdown; transport completion follows its delivery.
            f.receive(51);
            f.transport.inputShutdown = true;
            transport.completed(null);
            shutdown.get(3, TimeUnit.SECONDS);

            assertEquals(List.of(51), f.received);
            assertEquals(1, f.inputEvents.get());
            f.assertHalfClosed(true);

            f.send(52);
        }
    }

    @Test
    @Timeout(10)
    public void transportCancellationAllowsAnotherInputShutdown() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            f.transport.pendingInput = new BasicFuture<>();
            Future<?> shutdown = f.channel.shutdownInput();
            f.transport.pendingInput.cancel(false);

            assertTrue(shutdown.isCancelled());
            assertFalse(f.channel.isInputAdmissionClosed());
            f.receive(21);
            f.assertNoCloseEvents();

            f.transport.pendingInput = null;
            f.channel.shutdownInput().get(3, TimeUnit.SECONDS);
            assertEquals(2, f.transport.inputShutdowns.get());
            assertEquals(1, f.inputEvents.get());
        }
    }

    @Test
    @Timeout(10)
    public void cancellingTheWaitDoesNotDiscardTransportEof() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            CompletableFuture<SoInputCloseEvent> published = new CompletableFuture<>();
            f.context.subscribeEvent(f.channel.getChannelId(), SubscribeMode.SYNC, payload -> {
                if (payload.getEvent().getData() instanceof SoInputCloseEvent event) {
                    published.complete(event);
                }
            });
            f.transport.pendingInput = new BasicFuture<>();
            Future<?> shutdown = f.channel.shutdownInput();
            shutdown.cancel(false);
            f.receive(22);

            f.transport.inputShutdown = true;
            f.transport.pendingInput.completed(null);
            assertTrue(published.get(3, TimeUnit.SECONDS).isLocal());
            assertTrue(shutdown.isCancelled());
            assertEquals(1, f.inputEvents.get());
            f.assertHalfClosed(true);
            f.send(23);
        }
    }

    @Test
    @Timeout(10)
    public void closedTransportRejectsImmediateAndPendingWritableNotifications() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            f.channel.setSendBufferWatermarks(0, 1);
            synchronized (f.channel) {
                f.channel.sendData(ByteBuf.wrap(new byte[] { 1 }));
            }
            var waiting = f.channel.whenWritable();
            assertFalse(waiting.isDone());

            f.transport.shutdownOutput();
            f.channel.wContext.purge(null);
            assertFalse(f.channel.isWritable());
            assertInstanceOf(SoCloseException.class, waiting.getCause());
            assertInstanceOf(SoCloseException.class, f.channel.whenWritable().getCause());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asynchronousInputFailurePreservesTheCauseAndAllowsRetry() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            Future<Void> transport = new BasicFuture<>();
            f.transport.pendingInput = transport;
            Future<?> shutdown = f.channel.shutdownInput();
            IOException failure = new IOException("asynchronous input shutdown failed");
            transport.failed(failure);

            assertSame(failure, shutdown.getCause());
            f.assertOpen();
            f.assertNoCloseEvents();

            f.receive(61);
            f.send(62);

            f.transport.pendingInput = null;
            Future<?> retried = f.channel.shutdownInput();
            assertNotSame(shutdown, retried);
            retried.get(3, TimeUnit.SECONDS);

            assertEquals(1, f.inputEvents.get());
            f.assertHalfClosed(true);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportDirectionStateIsVisibleWithoutDuplicatedChannelFlags() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            f.transport.shutdownOutput();
            f.assertHalfClosed(false);
            assertFalse(f.channel.isWritable());
            assertTrue(f.channel.shutdownOutput().isDone());
            assertEquals(1, f.transport.outputShutdowns.get());

            f.receive(71);
        }
        try (Fixture f = new Fixture(true, true)) {
            f.transport.shutdownInput().get(3, TimeUnit.SECONDS);
            f.assertHalfClosed(true);

            ByteBuf late = ByteBuf.wrap(new byte[] { 72 });
            f.channel.notifyRcvSingle(late);

            assertEquals(0, late.refCnt());
            assertTrue(f.received.isEmpty());

            f.send(73);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportOutputEndCannotLeaveGracefulCloseWaitingOnUnsendableData() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            f.holdOutput = true;
            ByteBuf buffered = ByteBuf.wrap(new byte[] { 81 });
            f.channel.sendData(buffered).get(3, TimeUnit.SECONDS);
            assertEquals(1, buffered.refCnt(), "the encoder still owns the buffered message");

            f.transport.shutdownOutput();
            f.channel.close().get(3, TimeUnit.SECONDS);
            f.closed.get(3, TimeUnit.SECONDS);

            assertEquals(0, buffered.refCnt());
            assertEquals(1, f.transport.closes.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void inputOnlyTransportRejectsOutputShutdownWithoutClosingEitherDirection() throws Throwable {
        try (Fixture f = new Fixture(true, false)) {
            Future<?> rejected = f.channel.shutdownOutput();
            assertTrue(rejected.isDone());
            assertInstanceOf(UnsupportedOperationException.class, rejected.getCause());
            assertEquals(0, f.transport.outputShutdowns.get());
            f.assertOpen();
            f.assertNoCloseEvents();

            f.receive(11);
            f.send(12);

            Future<NetChannel> shutdown = f.channel.shutdownInput();
            shutdown.get(3, TimeUnit.SECONDS);

            assertSame(shutdown, f.channel.shutdownInput());
            f.assertHalfClosed(true);
            assertEquals(1, f.transport.inputShutdowns.get());
            assertEquals(1, f.inputEvents.get());
            assertEquals(0, f.outputEvents.get());

            f.send(13);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputOnlyTransportRejectsInputShutdownWithoutClosingEitherDirection() throws Throwable {
        try (Fixture f = new Fixture(false, true)) {
            Future<?> rejected = f.channel.shutdownInput();
            assertTrue(rejected.isDone());
            assertInstanceOf(UnsupportedOperationException.class, rejected.getCause());
            assertEquals(0, f.transport.inputShutdowns.get());
            f.assertOpen();
            f.assertNoCloseEvents();

            f.receive(21);
            f.send(22);

            Future<NetChannel> shutdown = f.channel.shutdownOutput();
            shutdown.get(3, TimeUnit.SECONDS);

            assertSame(shutdown, f.channel.shutdownOutput());
            f.assertHalfClosed(false);
            assertEquals(1, f.transport.outputShutdowns.get());
            assertEquals(1, f.outputEvents.get());
            assertEquals(0, f.inputEvents.get());

            f.receive(23);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void supportedInputFailurePreservesTheCauseAndAllowsRetry() throws Throwable {
        try (Fixture f = new Fixture(true, false)) {
            IOException failure = new IOException("native input shutdown failed");
            f.transport.inputFailure = failure;
            Future<?> rejected = f.channel.shutdownInput();
            assertTrue(rejected.isDone());
            assertSame(failure, rejected.getCause());
            f.assertOpen();
            f.assertNoCloseEvents();

            f.receive(31);
            f.send(32);

            f.transport.inputFailure = null;
            Future<NetChannel> retried = f.channel.shutdownInput();
            assertNotSame(rejected, retried);
            retried.get(3, TimeUnit.SECONDS);

            f.assertHalfClosed(true);
            assertEquals(2, f.transport.inputShutdowns.get());
            assertEquals(1, f.inputEvents.get());

            f.send(33);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bothLocalDirectionsCloseTheConnectionInEitherOrder() throws Throwable {
        for (boolean inputFirst : new boolean[] { true, false }) {
            try (Fixture f = new Fixture(true, true)) {
                Future<?> first = inputFirst ? f.channel.shutdownInput() : f.channel.shutdownOutput();
                first.get(3, TimeUnit.SECONDS);

                f.assertHalfClosed(inputFirst);
                assertEquals(0, f.transport.closes.get());

                Future<?> second = inputFirst ? f.channel.shutdownOutput() : f.channel.shutdownInput();
                second.get(3, TimeUnit.SECONDS);
                f.closed.get(3, TimeUnit.SECONDS);

                assertTrue(f.channel.isClose());
                assertFalse(f.channel.isHalfClosed());
                assertTrue(f.channel.isInputClosed());
                assertTrue(f.channel.isOutputClosed());

                f.channel.shutdownInput().get(3, TimeUnit.SECONDS);
                f.channel.shutdownOutput().get(3, TimeUnit.SECONDS);

                assertEquals(1, f.transport.inputShutdowns.get());
                assertEquals(1, f.transport.outputShutdowns.get());
                assertEquals(1, f.transport.closes.get());
                assertEquals(1, f.inputEvents.get());
                assertEquals(1, f.outputEvents.get());
                assertEquals(1, f.farewells.get());
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseFailsPendingInputShutdownAndReleasesBufferedInput() throws Throwable {
        try (Fixture f = new Fixture(true, true)) {
            f.holdInput = true;
            ByteBuf buffered = ByteBuf.wrap(new byte[] { 41 });
            f.channel.notifyRcvSingle(buffered);
            Future<?> shutdown = f.channel.shutdownInput();
            assertFalse(shutdown.isDone());

            f.channel.closeNow();
            f.closed.get(3, TimeUnit.SECONDS);

            assertTrue(shutdown.isDone());
            assertInstanceOf(SoCloseException.class, shutdown.getCause());
            assertEquals(0, buffered.refCnt());
            assertEquals(1, f.transport.closes.get());
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final    SoContextService        context             = WriteRetryTestHelper.createContextService();
        private final    AtomicInteger           inputEvents         = new AtomicInteger();
        private final    AtomicInteger           outputEvents        = new AtomicInteger();
        private final    AtomicInteger           farewells           = new AtomicInteger();
        private final    CompletableFuture<Void> closed              = new CompletableFuture<>();
        private final    List<Integer>           received            = new CopyOnWriteArrayList<>();
        private final    List<Boolean>           outputClosedAtEvent = new CopyOnWriteArrayList<>();
        private final    TestTransport           transport;
        private final    NetChannel              channel;
        private volatile boolean                 holdInput;
        private volatile boolean                 holdOutput;

        private Fixture(boolean inputSupported, boolean outputSupported) throws Throwable {
            this.transport = new TestTransport(inputSupported, outputSupported);
            this.channel = new NetChannel(1L, new NetMonitor(), null, ctx -> ctx.addLast("observer", new ProtoDuplex<Object, Object, ByteBuf, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext ctx, boolean isRcv, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                    if (!holdInput) {
                        while (rcvUp.hasMore())
                            received.add((Integer) rcvUp.takeMessage());
                    }
                    while (!holdOutput && sndUp.hasMore() && sndDown.hasSlot())
                        sndDown.offerMessage(sndUp.takeMessage());

                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext ctx, SoEvent event, boolean isRcv) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        inputEvents.incrementAndGet();
                    } else if (event.getData() instanceof SoOutputCloseEvent) {
                        outputClosedAtEvent.add(ctx.getChannel().isOutputClosed());
                        outputEvents.incrementAndGet();
                    } else if (event.getData() == SoCloseEvent.INSTANCE) {
                        farewells.incrementAndGet();
                    }
                    return true;
                }
            }), this.transport, this.context);
            this.channel.onClose(ignored -> this.closed.complete(null));
            this.context.initChannel(this.channel, true);
        }

        private void assertOpen() {
            assertFalse(this.channel.isClose());
            assertFalse(this.channel.isInputClosed());
            assertFalse(this.channel.isOutputClosed());
            assertFalse(this.channel.isHalfClosed());
            assertTrue(this.channel.isWritable());
        }

        private void assertNoCloseEvents() {
            assertEquals(0, this.inputEvents.get());
            assertEquals(0, this.outputEvents.get());
            assertEquals(0, this.farewells.get());
        }

        private void assertHalfClosed(boolean input) {
            assertFalse(this.channel.isClose());
            assertTrue(this.channel.isHalfClosed());
            assertEquals(input, this.channel.isInputClosed());
            assertEquals(!input, this.channel.isOutputClosed());
            assertTrue(this.context.isHalfClosed(this.channel.getChannelId()));
            assertEquals(input, this.context.isInputClosed(this.channel.getChannelId()));
            assertEquals(!input, this.context.isOutputClosed(this.channel.getChannelId()));
        }

        private void receive(int value) throws Throwable {
            this.channel.notifyRcvSingle(value);
            assertEquals(Integer.valueOf(value), this.received.get(this.received.size() - 1));
        }

        private void send(int value) throws Exception {
            ByteBuf bytes = ByteBuf.wrap(new byte[] { (byte) value });
            this.channel.sendData(bytes).get(3, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] { (byte) value }, this.transport.sent.get(this.transport.sent.size() - 1));
            assertEquals(0, bytes.refCnt());
        }

        @Override
        public void close() {
            this.channel.closeNow();
            this.context.shutdown();
        }
    }

    private static final class TestTransport implements AsyncChannel {
        private final    boolean       inputSupported;
        private final    boolean       outputSupported;
        private final    SoConfig      config          = TcpProvider.newConfig();
        private final    AtomicInteger inputShutdowns  = new AtomicInteger();
        private final    AtomicInteger outputShutdowns = new AtomicInteger();
        private final    AtomicInteger closes          = new AtomicInteger();
        private final    List<byte[]>  sent            = new CopyOnWriteArrayList<>();
        private volatile IOException   inputFailure;
        private volatile boolean       inputShutdown;
        private          Future<Void>  pendingInput;

        private TestTransport(boolean inputSupported, boolean outputSupported) {
            this.inputSupported = inputSupported;
            this.outputSupported = outputSupported;
        }

        @Override
        public long getChannelId() {
            return 1L;
        }

        @Override
        public SoConfig getSoConfig() {
            return this.config;
        }

        @Override
        public SocketAddress getLocalAddress() {
            return null;
        }

        @Override
        public SocketAddress getRemoteAddress() {
            return null;
        }

        @Override
        public boolean isOpen() {
            return this.closes.get() == 0;
        }

        @Override
        public void close() {
            this.closes.incrementAndGet();
        }

        @Override
        public boolean isInputShutdown() {
            return this.inputShutdown;
        }

        @Override
        public boolean isOutputShutdown() {
            return this.outputShutdowns.get() != 0;
        }

        @Override
        public boolean supportsInputShutdown() {
            return this.inputSupported;
        }

        @Override
        public boolean supportsOutputShutdown() {
            return this.outputSupported;
        }

        @Override
        public Future<Void> shutdownInput() throws IOException {
            this.inputShutdowns.incrementAndGet();
            if (this.inputFailure != null) {
                throw this.inputFailure;
            }
            if (this.pendingInput != null) {
                return this.pendingInput;
            }

            this.inputShutdown = true;
            return Futures.buildCompleted(null);
        }

        @Override
        public void shutdownOutput() {
            this.outputShutdowns.incrementAndGet();
        }

        @Override
        public void write(NetChannel channel, SoSndContext queue) {
            SoSndData data;
            while ((data = queue.popData()) != null) {
                while (data.hasReadable())
                    this.sent.add(data.transferPull());
                data.completed();
            }
        }

        @Override
        public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
            throw new UnsupportedOperationException("The test transport is registered directly");
        }
    }
}
