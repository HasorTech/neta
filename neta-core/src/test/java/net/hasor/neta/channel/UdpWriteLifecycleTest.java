/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.nio.channels.InterruptedByTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.udp.AbstractUdpWriteTask;
import net.hasor.neta.channel.transport.udp.UdpAsyncChannel;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;
import net.hasor.neta.channel.transport.udp.UdpWriteTask;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class UdpWriteLifecycleTest {
    @Test
    public void completionResumesDataEnqueuedAfterTheEmptyCheck() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Item first = fixture.enqueue();
            fixture.async.write(fixture.channel, fixture.queue);
            Submission<?> ending = fixture.context.submissions.get(0);
            finish(ending.task);
            assertTrue(fixture.queue.isEmpty());
            first.future.get(1, TimeUnit.SECONDS);

            // 任务已观察到空队列，但完成通知还未释放 writing 门控。
            Item second = fixture.enqueue();
            fixture.async.write(fixture.channel, fixture.queue);
            assertEquals(1, fixture.context.submissions.size());
            ending.complete();

            // 释放门控后必须重新检查队列，第二份数据不依赖后续发送或主动 flush。
            assertEquals(2, fixture.context.submissions.size());
            Submission<?> resumed = fixture.context.submissions.get(1);
            finish(resumed.task);
            resumed.complete();
            second.future.get(1, TimeUnit.SECONDS);

            // SoSndData releases buffers in finally after completing the future. Check on
            // the fixture's sole worker, behind that completion, rather than racing it.
            assertTrue(WriteRetryTestHelper.onWorker(fixture.channel, second.buffer::isFree));
            assertTrue(fixture.queue.isEmpty());
        }
    }

    @Test
    public void failedTaskReleasesQueuedBufferAndCompletesSendExceptionally() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Item pending = fixture.enqueue();
            fixture.async.write(fixture.channel, fixture.queue);
            IOException failure = new IOException("task failed before sending");
            fixture.context.submissions.get(0).future.failed(failure);

            assertTrue(pending.future.isDone());
            assertSame(failure, pending.future.getCause());
            assertTrue(pending.buffer.isFree());
            assertTrue(fixture.queue.isEmpty());
            assertEquals(1, fixture.context.submissions.size());
        }
    }

    @Test
    public void sendExceptionFailsOnlyTheCurrentPacketWithoutInfiniteRetry() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Item pending = fixture.enqueue();
            IOException failure = new IOException("datagram rejected");
            AbstractUdpWriteTask task = new AbstractUdpWriteTask(fixture.channel, fixture.queue, fixture.context) {
                @Override
                protected boolean isChannelOpen() {
                    return true;
                }

                @Override
                protected int doSend(byte[] bytes) throws IOException {
                    throw failure;
                }
            };
            finish(task);

            assertTrue(pending.future.isDone());
            assertInstanceOf(SoSndException.class, pending.future.getCause());
            assertSame(failure, pending.future.getCause().getCause());
            assertTrue(pending.buffer.isFree());
            assertTrue(fixture.queue.isEmpty());
        }
    }

    @Test
    public void successfulRetryLeavesTheNextDatagramItsFullRetryBudget() throws Exception {
        UdpSoConfig config = new UdpSoConfig();
        config.setSndWriteRetryCount(1);
        config.setSndWriteRetryIntervalMs(300);

        try (Fixture fixture = new Fixture(config)) {
            Item first = fixture.enqueue((byte) 'A');
            Item second = fixture.enqueue((byte) 'B');
            var task = new UdpWriteTask(fixture.channel, fixture.socket, fixture.queue, fixture.context) {
                private int attempts;

                @Override
                protected int doSend(byte[] data) throws IOException {
                    if (++this.attempts == 1 || this.attempts == 3) {
                        throw new InterruptedByTimeoutException();
                    }
                    return super.doSend(data);
                }
            };

            task.run();
            assertEquals(300, task.getDelayTime());
            assertEquals(TimeUnit.MILLISECONDS, task.getDelayUnit());
            assertFalse(first.future.isDone());

            // Each first attempt times out. Both retries use the real socket.
            finish(task);
            first.future.get(1, TimeUnit.SECONDS);
            second.future.get(1, TimeUnit.SECONDS);
            assertEquals(4, task.attempts);
            assertTrue(WriteRetryTestHelper.onWorker(fixture.channel, first.buffer::isFree));
            assertTrue(WriteRetryTestHelper.onWorker(fixture.channel, second.buffer::isFree));
            assertTrue(fixture.queue.isEmpty());

            fixture.receiver.setSoTimeout(1000);
            for (byte expected : new byte[] { 'A', 'B' }) {
                var packet = new DatagramPacket(new byte[16], 16);
                fixture.receiver.receive(packet);
                assertEquals(1, packet.getLength());
                assertEquals(expected, packet.getData()[0]);
            }
        }
    }

    @Test
    public void exhaustedWriteTimeoutIsReportedAsFailure() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Item pending = fixture.enqueue();
            AbstractUdpWriteTask task = new AbstractUdpWriteTask(fixture.channel, fixture.queue, fixture.context) {
                @Override
                protected boolean isChannelOpen() {
                    return true;
                }

                @Override
                protected int doSend(byte[] bytes) throws IOException {
                    throw new InterruptedByTimeoutException();
                }
            };
            task.run();

            assertEquals(0, task.getDelayTime());
            assertTrue(pending.future.isDone());
            assertInstanceOf(SoWriteTimeoutException.class, pending.future.getCause());
            assertTrue(pending.buffer.isFree());
            assertTrue(fixture.queue.isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 10, 50, 150, 300 })
    public void retriesKeepTheDatagramUntilExhaustionAndResetForTheNext(int intervalMs) throws Exception {
        UdpSoConfig config = new UdpSoConfig();
        config.setSndWriteRetryCount(3);
        config.setSndWriteRetryIntervalMs(intervalMs);

        try (Fixture fixture = new Fixture(config)) {
            List<byte[]> attempts = new ArrayList<>();
            AbstractUdpWriteTask task = new AbstractUdpWriteTask(fixture.channel, fixture.queue, fixture.context) {
                @Override
                protected boolean isChannelOpen() {
                    return true;
                }

                @Override
                protected int doSend(byte[] bytes) throws IOException {
                    attempts.add(bytes);
                    throw new InterruptedByTimeoutException();
                }
            };

            for (byte payload : new byte[] { 7, 9 }) {
                attempts.clear();
                Item pending = fixture.enqueue(payload);
                for (int attempt = 1; attempt <= 3; attempt++) {
                    task.run();
                    assertEquals(attempt, attempts.size());
                    assertArrayEquals(new byte[] { payload }, attempts.get(attempt - 1));
                    assertEquals(intervalMs, task.getDelayTime());
                    assertEquals(TimeUnit.MILLISECONDS, task.getDelayUnit());
                    assertFalse(pending.future.isDone());
                    assertFalse(pending.buffer.isFree());
                }

                task.run();
                assertEquals(4, attempts.size());
                assertArrayEquals(new byte[] { payload }, attempts.get(3));
                assertEquals(0, task.getDelayTime());
                assertTrue(pending.future.isDone());
                assertInstanceOf(SoWriteTimeoutException.class, pending.future.getCause());
                assertTrue(pending.buffer.isFree());
                assertTrue(fixture.queue.isEmpty());
            }

            task.run();
            assertEquals(DefaultSoTask.SoTaskStatus.Finish, task.getStatus());
        }
    }

    private static void finish(DefaultSoTask task) {
        for (int step = 0; step < 5; step++) {
            task.run();
            if (task.getStatus() == DefaultSoTask.SoTaskStatus.Finish) {
                return;
            }
        }

        fail("Send task did not drain");
    }

    private static final class Item {
        private final ByteBuf                 buffer;
        private final BasicFuture<NetChannel> future = new BasicFuture<>();

        private Item(byte payload) {
            this.buffer = ByteBuf.wrap(new byte[] { payload });
        }
    }

    private record Submission<T>(DefaultSoTask task, BasicFuture<T> future, T result) {

        private void complete() {
            this.future.completed(this.result);
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Submission<?> other && Objects.equals(this.task, other.task) && Objects.equals(this.future, other.future) && Objects.equals(this.result, other.result);
        }

        @Override
        public String toString() {
            return "Submission[task=" + this.task + ", future=" + this.future + ", result=" + this.result + "]";
        }
    }

    private static final class ControlledContext extends SoContextService {
        private final List<Submission<?>> submissions = new ArrayList<>();

        private ControlledContext() {
            super(configuration(), null);
        }

        @Override
        public <T> Future<T> submitWrite(DefaultSoTask task, T result) {
            BasicFuture<T> future = new BasicFuture<>();
            this.submissions.add(new Submission<>(task, future, result));
            return future;
        }

        private static NetConfig configuration() {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(1);
            config.setPrintLog(false);
            return config;
        }
    }

    private static final class Peer extends UdpAsyncChannel {
        private Peer(DatagramChannel socket, SoContextService context, InetSocketAddress remote, UdpSoConfig config) throws IOException {
            super(1, socket, context, remote, config);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final ControlledContext context = new ControlledContext();
        private final SoSndContext      queue   = new SoSndContext();
        private final DatagramSocket    receiver;
        private final DatagramChannel   socket;
        private final Peer              async;
        private final NetChannel        channel;

        private Fixture() throws Exception {
            this(new UdpSoConfig());
        }

        private Fixture(UdpSoConfig config) throws Exception {
            this.receiver = new DatagramSocket(new InetSocketAddress("::1", 0));
            InetSocketAddress remote = new InetSocketAddress("::1", this.receiver.getLocalPort());
            this.socket = DatagramChannel.open();
            this.socket.connect(remote);
            this.async = new Peer(this.socket, this.context, remote, config);
            this.channel = new NetChannel(1, new NetMonitor(), null, stack -> {
            }, this.async, this.context) {
            };
        }

        private Item enqueue() {
            return enqueue((byte) 7);
        }

        private Item enqueue(byte payload) {
            Item item = new Item(payload);
            item.buffer.markWriter();
            this.queue.offer(new SoSndData(1, new Object[] { item.buffer }, item.future, this.channel));
            return item;
        }

        @Override
        public void close() throws Exception {
            this.queue.purge(new IOException("fixture closing"));
            for (Submission<?> submission : this.context.submissions) {
                submission.future.cancel();
            }
            this.socket.close();
            this.receiver.close();
            this.context.shutdown();
        }
    }
}
