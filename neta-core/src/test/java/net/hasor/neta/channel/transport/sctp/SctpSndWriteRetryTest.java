/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.InterruptedByTimeoutException;
import java.nio.channels.spi.SelectorProvider;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.Association;
import com.sun.nio.sctp.MessageInfo;
import com.sun.nio.sctp.NotificationHandler;
import com.sun.nio.sctp.SctpSocketOption;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.DefaultSoTask.SoTaskStatus;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class SctpSndWriteRetryTest {
    @Test
    public void retryConfigurationPreservesSwapCapacities() {
        SctpSoConfig config = new SctpSoConfig();
        assertEquals(0, config.getSndWriteRetryCount());
        assertEquals(50, config.getSndWriteRetryIntervalMs());

        config.setSwapRcvBuf(32768);
        config.setSwapSndBuf(8192);
        config.setSndWriteRetryCount(2);
        config.setSndWriteRetryIntervalMs(75);
        assertEquals(2, config.getSndWriteRetryCount());
        assertEquals(75, config.getSndWriteRetryIntervalMs());
        assertEquals(32768, config.getSwapRcvBuf());
        assertEquals(8192, config.getSwapSndBuf());
    }

    @Test
    public void defaultTimeoutFailsTheSendAndReleasesTheBody() throws Throwable {
        try (Fixture f = new Fixture(new SctpSoConfig())) {
            MessageInfo info = MessageInfo.createOutgoing(null, 3);
            ByteBuf buffer = ByteBuf.wrap(new byte[] { 1, 2, 3 });
            Future<?> sent = f.send(SctpMessage.of(info, buffer));
            f.socket.outcomes.add(Result.TIMEOUT);

            f.task.run();
            f.assertAttempt(0, info, new byte[] { 1, 2, 3 });
            assertEquals(0, f.task.getDelayTime());
            assertInstanceOf(SoWriteTimeoutException.class, sent.getCause());
            assertTrue(buffer.isFree());

            f.task.run();
            assertEquals(SoTaskStatus.Finish, f.task.getStatus());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 10, 50, 150, 300 })
    public void keepsPayloadAndMetadataUntilRetryExhaustion(int intervalMs) throws Throwable {
        SctpSoConfig config = new SctpSoConfig();
        config.setSwapSndBuf(8192);
        config.setSndWriteRetryCount(3);
        config.setSndWriteRetryIntervalMs(intervalMs);

        try (Fixture f = new Fixture(config)) {
            for (int packet = 0; packet < 2; packet++) {
                byte[] payload = { 7, (byte) packet, 9 };
                MessageInfo info = MessageInfo.createOutgoing(null, 3 + packet).payloadProtocolID(12).unordered(true);
                ByteBuf buffer = ByteBuf.wrap(payload);
                Future<?> sent = f.send(SctpMessage.of(info, buffer));
                f.socket.attempts.clear();
                for (int i = 0; i < 4; i++) {
                    f.socket.outcomes.add(Result.TIMEOUT);
                }

                for (int attempt = 0; attempt < 3; attempt++) {
                    f.task.run();
                    f.assertAttempt(attempt, info, payload);
                    assertEquals(8192, f.socket.attempts.get(attempt).capacity);
                    assertEquals(intervalMs, f.task.getDelayTime());
                    assertEquals(TimeUnit.MILLISECONDS, f.task.getDelayUnit());
                    assertFalse(sent.isDone());
                    assertFalse(buffer.isFree());
                }

                f.task.run();
                f.assertAttempt(3, info, payload);
                assertEquals(0, f.task.getDelayTime());
                assertInstanceOf(SoWriteTimeoutException.class, sent.getCause());
                assertTrue(buffer.isFree());
            }

            f.task.run();
            assertEquals(SoTaskStatus.Finish, f.task.getStatus());
        }
    }

    @Test
    public void successfulRetryDoesNotConsumeTheNextMessagesRetryBudget() throws Throwable {
        SctpSoConfig config = new SctpSoConfig();
        config.setSndWriteRetryCount(1);
        config.setSndWriteRetryIntervalMs(25);

        try (Fixture f = new Fixture(config)) {
            for (int packet = 0; packet < 2; packet++) {
                byte[] payload = { 4, (byte) packet };
                ByteBuf buffer = ByteBuf.wrap(new byte[] { 99, payload[0], payload[1] });
                buffer.skipReadableBytes(1);
                Future<?> sent = f.send(buffer);
                f.socket.attempts.clear();
                f.socket.outcomes.add(Result.TIMEOUT);
                f.socket.outcomes.add(Result.BLOCKED);
                f.socket.outcomes.add(Result.SENT);

                f.task.run();
                assertEquals(25, f.task.getDelayTime());
                assertFalse(sent.isDone());

                f.task.run();
                assertEquals(50, f.task.getDelayTime());
                assertFalse(sent.isDone());

                f.task.run();
                assertSame(f.channel, sent.get(3, TimeUnit.SECONDS));
                assertEquals(3, f.socket.attempts.size());
                MessageInfo info = f.socket.attempts.get(0).info;
                assertEquals(0, info.streamNumber());
                for (int attempt = 0; attempt < 3; attempt++) {
                    f.assertAttempt(attempt, info, payload);
                }
            }
        }
    }

    @Test
    public void socketFailureDropsOnlyTheCurrentBatch() throws Throwable {
        try (Fixture f = new Fixture(new SctpSoConfig())) {
            ByteBuf failedBody = ByteBuf.wrap(new byte[] { 11 });
            ByteBuf discardedTail = ByteBuf.wrap(new byte[] { 12 });
            Future<?> failed = f.send(failedBody, discardedTail);
            Future<?> following = f.send(ByteBuf.wrap(new byte[] { 13 }));
            f.socket.outcomes.add(Result.ERROR);
            f.socket.outcomes.add(Result.SENT);

            f.task.run();
            assertInstanceOf(SoSndException.class, failed.getCause());
            assertTrue(failedBody.isFree());
            assertTrue(discardedTail.isFree());
            assertFalse(following.isDone());
            assertFalse(f.channel.isClose());

            f.task.run();
            assertSame(f.channel, following.get(3, TimeUnit.SECONDS));
            assertEquals(2, f.socket.attempts.size());
            assertArrayEquals(new byte[] { 11 }, f.socket.attempts.get(0).payload);
            assertArrayEquals(new byte[] { 13 }, f.socket.attempts.get(1).payload);
        }
    }

    @Test
    public void closedSocketFailsEveryPendingBatch() throws Throwable {
        try (Fixture f = new Fixture(new SctpSoConfig())) {
            ByteBuf first = ByteBuf.wrap(new byte[] { 21 });
            ByteBuf second = ByteBuf.wrap(new byte[] { 22 });
            Future<?> active = f.send(first);
            Future<?> following = f.send(second);
            f.socket.outcomes.add(Result.CLOSED);

            f.task.run();
            assertInstanceOf(ClosedChannelException.class, active.getCause());
            assertInstanceOf(ClosedChannelException.class, following.getCause());
            assertTrue(first.isFree());
            assertTrue(second.isFree());
            assertTrue(f.channel.isClose());
            assertEquals(SoTaskStatus.Finish, f.task.getStatus());
            assertEquals(1, f.socket.attempts.size());
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final SoContextService context = WriteRetryTestHelper.createContextService();
        private final ProbeSocket      socket  = new ProbeSocket();
        private final NetChannel       channel;
        private       SctpWriteTask    task;

        private Fixture(SctpSoConfig config) throws Throwable {
            SocketAddress address = new InetSocketAddress("127.0.0.1", 12345);
            try {
                SctpAsyncChannel transport = new SctpAsyncChannel(1, this.socket, address, address, this.context, config) {
                    @Override
                    public void write(NetChannel channel, SoSndContext queue) {
                        // Keep control of task steps while the channel supplies its real outbound queue.
                        if (Fixture.this.task == null) {
                            Fixture.this.task = new SctpWriteTask(channel, Fixture.this.socket, queue, Fixture.this.context);
                        }
                    }
                };
                this.channel = new SctpChannel(null, stack -> {
                }, transport, this.context);
                this.context.initChannel(this.channel, true);
            } catch (Throwable failure) {
                this.socket.close();
                this.context.shutdown();
                throw failure;
            }
        }

        private Future<?> send(Object... data) throws Exception {
            Future<?> result = WriteRetryTestHelper.onWorker(this.channel, () -> this.channel.sendData(data));
            assertNotNull(this.task);
            assertFalse(result.isDone());
            return result;
        }

        private void assertAttempt(int index, MessageInfo expected, byte[] bytes) {
            Attempt attempt = this.socket.attempts.get(index);
            assertSame(expected, attempt.info);
            assertArrayEquals(bytes, attempt.payload);
        }

        @Override
        public void close() throws IOException {
            this.channel.closeNow();
            this.context.shutdown();
        }
    }

    private enum Result {
        TIMEOUT,
        BLOCKED,
        SENT,
        ERROR,
        CLOSED
    }

    private static final class Attempt {
        private final byte[]      payload;
        private final MessageInfo info;
        private final int         capacity;

        private Attempt(ByteBuffer source, MessageInfo info) {
            this.payload = new byte[source.remaining()];
            source.duplicate().get(this.payload);
            this.info = info;
            this.capacity = source.capacity();
        }
    }

    private static final class ProbeSocket extends com.sun.nio.sctp.SctpChannel {
        private final List<Attempt>      attempts = new ArrayList<>();
        private final ArrayDeque<Result> outcomes = new ArrayDeque<>();

        private ProbeSocket() {
            super(SelectorProvider.provider());
        }

        @Override
        public int send(ByteBuffer source, MessageInfo info) throws IOException {
            this.attempts.add(new Attempt(source, info));
            Result result = this.outcomes.remove();
            if (result == Result.TIMEOUT) {
                throw new InterruptedByTimeoutException();
            }
            if (result == Result.BLOCKED) {
                return 0;
            }
            if (result == Result.ERROR) {
                throw new IOException("send failed");
            }
            if (result == Result.CLOSED) {
                throw new ClosedChannelException();
            }

            int bytes = source.remaining();
            source.position(source.limit());
            return bytes;
        }

        @Override
        public <T> com.sun.nio.sctp.SctpChannel setOption(SctpSocketOption<T> name, T value) {
            return this;
        }

        @Override
        protected void implCloseSelectableChannel() {
        }

        @Override
        protected void implConfigureBlocking(boolean block) {
        }

        @Override
        public Association association() {
            throw new UnsupportedOperationException();
        }

        @Override
        public com.sun.nio.sctp.SctpChannel bind(SocketAddress address) {
            throw new UnsupportedOperationException();
        }

        @Override
        public com.sun.nio.sctp.SctpChannel bindAddress(InetAddress address) {
            throw new UnsupportedOperationException();
        }

        @Override
        public com.sun.nio.sctp.SctpChannel unbindAddress(InetAddress address) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean connect(SocketAddress address) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean connect(SocketAddress address, int maxOut, int maxIn) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isConnectionPending() {
            return false;
        }

        @Override
        public boolean finishConnect() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<SocketAddress> getAllLocalAddresses() {
            return Set.of();
        }

        @Override
        public Set<SocketAddress> getRemoteAddresses() {
            return Set.of();
        }

        @Override
        public com.sun.nio.sctp.SctpChannel shutdown() {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T getOption(SctpSocketOption<T> name) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<SctpSocketOption<?>> supportedOptions() {
            return Set.of();
        }

        @Override
        public <T> MessageInfo receive(ByteBuffer target, T attachment, NotificationHandler<T> handler) {
            throw new UnsupportedOperationException();
        }
    }
}
