/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.SoRcvException;
import net.hasor.neta.channel.SoSndException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class StreamLifecycleTest {
    private final ExecutorService executor = Executors.newFixedThreadPool(2);
    private final StreamSoConfig  config   = new StreamSoConfig(this.executor);

    @AfterEach
    void shutdown() throws InterruptedException {
        this.executor.shutdownNow();
        assertTrue(this.executor.awaitTermination(5, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @CsvSource({ "read,true", "read,false", "write,true", "write,false", "duplex,true", "duplex,false" })
    void gracefulCloseHonorsOwnershipOncePerDirection(String direction, boolean owned) throws Exception {
        var inputClosed = new AtomicInteger();
        var outputClosed = new AtomicInteger();
        var input = new ByteArrayInputStream(new byte[] { 1, 2, 3 }) {
            @Override
            public void close() {
                inputClosed.incrementAndGet();
            }
        };
        var output = new ByteArrayOutputStream() {
            @Override
            public void close() {
                outputClosed.incrementAndGet();
            }
        };
        boolean read = !direction.equals("write");
        boolean write = !direction.equals("read");
        this.config.setAutoClose(owned);
        var address = new StreamSocketAddress(read ? input : null, write ? output : null);
        var eof = new CountDownLatch(1);
        var closes = new AtomicInteger();
        try (NetManager manager = new NetManager()) {
            manager.subscribeEvent(p -> p.getEvent().getEventType() == SoInputCloseEvent.class, p -> eof.countDown());
            var channel = manager.connectSync(address, ctx -> {
            }, this.config);
            channel.onClose(c -> closes.incrementAndGet());
            assertTrue(eof.await(3, TimeUnit.SECONDS));
            assertTrue(channel.isInputClosed());
            assertEquals(read ? 3 : 0, channel.getRcvBytes());
            if (write) {
                channel.sendData(ByteBuf.wrap(new byte[] { 4, 5 })).get(3, TimeUnit.SECONDS);
                assertArrayEquals(new byte[] { 4, 5 }, output.toByteArray());
            }
            channel.close().get(3, TimeUnit.SECONDS);
            channel.closeNow();
            assertNull(manager.findChannel(channel.getChannelId()));
        }
        assertFalse(this.executor.isShutdown());
        this.executor.shutdown();
        assertTrue(this.executor.awaitTermination(3, TimeUnit.SECONDS));
        assertEquals(1, closes.get());
        assertEquals(owned && read ? 1 : 0, inputClosed.get());
        assertEquals(owned && write ? 1 : 0, outputClosed.get());
    }

    @Test
    void shutdownInputInterruptsOnlyReaderAndKeepsWritesOpen() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        InputStream input = new InputStream() {
            @Override
            public int read() throws IOException {
                started.countDown();
                try {
                    stopped.await(5, TimeUnit.SECONDS);
                    return -1;
                } catch (InterruptedException e) {
                    throw new IOException("reader interrupted", e);
                } finally {
                    stopped.countDown();
                }
            }
        };
        var hook = new CompletableFuture<StreamInterruptContext>();
        this.config.setOnInterrupt(context -> {
            hook.complete(context);
            throw new IllegalStateException("failed interrupt hook");
        });
        var output = new ByteArrayOutputStream();
        try (NetManager manager = new NetManager()) {
            var channel = manager.connectSync(new StreamSocketAddress(input, output), ctx -> {
            }, this.config);
            assertTrue(started.await(3, TimeUnit.SECONDS));
            channel.shutdownInput().get(3, TimeUnit.SECONDS);
            assertTrue(stopped.await(3, TimeUnit.SECONDS));
            var context = hook.get(3, TimeUnit.SECONDS);
            assertTrue(context.isRead());
            assertSame(input, context.getResource());
            assertTrue(context.getElapsedMillis() >= 0);
            assertFalse(channel.isOutputClosed());
            channel.sendData(ByteBuf.wrap(new byte[] { 42 })).get(3, TimeUnit.SECONDS);
            channel.close().get(3, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 42 }, output.toByteArray());
        } finally {
            stopped.countDown();
        }
    }

    @Test
    void queuedOperationsCannotStartAfterForceClose() throws Exception {
        BlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
        var config = new StreamSoConfig(tasks::add);
        config.setAutoClose(false);
        var input = new ByteArrayInputStream(new byte[32]);
        var output = new ByteArrayOutputStream();
        try (NetManager manager = new NetManager()) {
            var channel = manager.connectSync(new StreamSocketAddress(input, output), ctx -> {
            }, config);
            Runnable read = tasks.poll(3, TimeUnit.SECONDS);
            assertNotNull(read);
            ByteBuf data = ByteBuf.wrap(new byte[256]);
            var send = channel.sendData(data);
            Runnable write = tasks.poll(3, TimeUnit.SECONDS);
            assertNotNull(write);
            channel.closeNow();
            assertThrows(ExecutionException.class, () -> send.get(3, TimeUnit.SECONDS));
            this.executor.submit(read).get(3, TimeUnit.SECONDS);
            this.executor.submit(write).get(3, TimeUnit.SECONDS);
            assertTrue(tasks.isEmpty());
            assertEquals(32, input.available());
            assertEquals(0, output.size());
            assertEquals(0, data.refCnt());
            assertEquals(0, channel.getPendingSendBytes());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void lateWriteCannotFinishOrFlushAfterForceClose(boolean lateFailure) throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var writes = new AtomicInteger();
        var flushes = new AtomicInteger();
        OutputStream output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                writes.incrementAndGet();
                started.countDown();
                while (release.getCount() != 0) {
                    try {
                        if (!release.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("blocked write timeout");
                        }
                    } catch (InterruptedException ignore) {
                        // 模拟只能由资源提供方唤醒的写操作。
                    }
                }
                if (lateFailure) {
                    throw new IOException("late failure");
                }
            }

            @Override
            public void flush() {
                flushes.incrementAndGet();
            }
        };
        var hook = new CompletableFuture<StreamInterruptContext>();
        this.config.setAutoClose(false);
        this.config.setOnInterrupt(hook::complete);
        try (NetManager manager = new NetManager()) {
            var channel = manager.connectSync(new StreamSocketAddress(null, output), ctx -> {
            }, this.config);
            ByteBuf first = ByteBuf.wrap(new byte[1]);
            ByteBuf second = ByteBuf.wrap(new byte[1]);
            var send = channel.sendData(first);
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var pending = channel.sendData(second);
            channel.closeNow();
            assertSame(output, hook.get(3, TimeUnit.SECONDS).getResource());
            assertThrows(ExecutionException.class, () -> send.get(3, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
            release.countDown();
            this.executor.shutdown();
            assertTrue(this.executor.awaitTermination(3, TimeUnit.SECONDS));
            assertEquals(0, first.refCnt());
            assertEquals(0, second.refCnt());
            assertEquals(0, channel.getPendingSendBytes());
            assertEquals(0, channel.getSndBytes());
            assertEquals(1, writes.get());
            assertEquals(0, flushes.get());
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "read,inline", "read,reject", "read,io", "write,inline", "write,reject", "write,io", "write,flush" })
    void failedBlockingOperationClosesChannelAndReleasesResources(String direction, String failure) throws Exception {
        boolean read = direction.equals("read");
        Executor worker = switch (failure) {
            case "inline" -> Runnable::run;
            case "reject" -> task -> {
                throw new RejectedExecutionException("executor full");
            };
            default -> this.executor;
        };
        var released = new CountDownLatch(1);
        var input = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("read failed");
            }

            @Override
            public void close() {
                released.countDown();
            }
        };
        var output = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                if (failure.equals("io")) {
                    throw new IOException("write failed");
                }
            }

            @Override
            public void flush() throws IOException {
                throw new IOException("flush failed");
            }

            @Override
            public void close() {
                released.countDown();
            }
        };
        var error = new CompletableFuture<Throwable>();
        var closed = new CountDownLatch(1);
        var address = new StreamSocketAddress(read ? input : null, read ? null : output);
        try (NetManager manager = new NetManager()) {
            manager.subscribe(p -> !p.isSuccess() && p.isInbound() == read, p -> error.complete(p.getError()));
            var channel = manager.connectSync(address, ctx -> {
            }, new StreamSoConfig(worker));
            channel.onClose(c -> closed.countDown());
            ByteBuf data = null;
            if (!read) {
                data = ByteBuf.wrap(new byte[1]);
                var write = channel.sendData(data);
                assertThrows(ExecutionException.class, () -> write.get(3, TimeUnit.SECONDS));
            }
            Throwable cause = error.get(3, TimeUnit.SECONDS);
            assertTrue(read ? cause instanceof SoRcvException : cause instanceof SoSndException);
            if (failure.equals("inline") || failure.equals("reject")) {
                assertInstanceOf(RejectedExecutionException.class, cause.getCause());
            } else {
                assertInstanceOf(IOException.class, cause.getCause());
            }
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertTrue(released.await(3, TimeUnit.SECONDS));
            assertEquals(0, channel.getPendingSendBytes());
            if (data != null) {
                assertEquals(0, data.refCnt());
            }
        }
    }
}
