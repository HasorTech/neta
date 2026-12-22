/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.*;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class StreamChannelTest {
    private final ExecutorService executor = Executors.newFixedThreadPool(2);
    private final StreamSoConfig  config   = new StreamSoConfig(this.executor);

    @AfterEach
    void shutdown() throws InterruptedException {
        this.executor.shutdownNow();
        assertTrue(this.executor.awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void readOnlyHonorsBoundedChunksAndEof() throws Exception {
        try (NetManager manager = new NetManager()) {
            this.config.setSoRcvBuf(2);
            BlockingQueue<String> chunks = new LinkedBlockingQueue<>();
            var input = new ByteArrayInputStream("abcde".getBytes());
            NetChannel channel = manager.connectSync(new StreamSocketAddress(input, null), ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf content = src.takeMessage();
                    chunks.add(new String(content.asByteArray()));
                    content.release();
                }
                return ProtoStatus.Next;
            }), this.config);
            assertInstanceOf(StreamChannel.class, channel);
            assertTrue(channel.isOutputClosed());
            assertEquals("ab", chunks.poll(3, TimeUnit.SECONDS));
            assertEquals("cd", chunks.poll(3, TimeUnit.SECONDS));
            assertEquals("e", chunks.poll(3, TimeUnit.SECONDS));
            CountDownLatch closed = new CountDownLatch(1);
            channel.onClose(c -> closed.countDown());
            assertTrue(closed.await(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void writeOnlyDrainsBeforeCloseAndBorrowsOutput() throws Exception {
        this.config.setAutoClose(false);
        this.config.setSoSndBuf(2);
        PipedInputStream source = new PipedInputStream();
        try (NetManager manager = new NetManager(); source; PipedOutputStream sink = new PipedOutputStream(source)) {
            NetChannel channel = manager.connectSync(new StreamSocketAddress(null, sink), ctx -> {
            }, this.config);
            assertTrue(channel.isInputClosed());
            var write = channel.sendData(ByteBuf.wrap("12345".getBytes()));
            channel.close().get(3, TimeUnit.SECONDS);
            write.get(3, TimeUnit.SECONDS);
            sink.write('6');
            assertArrayEquals("123456".getBytes(), source.readNBytes(6));
            assertFalse(this.executor.isShutdown());
        }
    }

    @Test
    void blockedReadCannotDeliverAfterClose() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch unblock = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicInteger delivered = new AtomicInteger();
        InputStream input = new InputStream() {
            @Override
            public int read() {
                return -1;
            }

            @Override
            public int read(byte[] bytes) {
                started.countDown();
                while (unblock.getCount() > 0) {
                    try {
                        unblock.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        // This stream needs an application-specific wakeup.
                    }
                }
                finished.countDown();
                return 1;
            }
        };
        CompletableFuture<StreamInterruptContext> stopped = new CompletableFuture<>();
        this.config.setAutoClose(false);
        this.config.setOnInterrupt(stopped::complete);
        try (NetManager manager = new NetManager()) {
            NetChannel channel = manager.connectSync(new StreamSocketAddress(input, new ByteArrayOutputStream()), ctx -> ctx.nextDecoder((c, src, dst) -> {
                delivered.incrementAndGet();
                return ProtoStatus.Next;
            }), this.config);
            assertTrue(started.await(3, TimeUnit.SECONDS));
            channel.sendData(ByteBuf.wrap(new byte[3])).get(3, TimeUnit.SECONDS);
            channel.closeNow();
            var interrupt = stopped.get(3, TimeUnit.SECONDS);
            assertSame(channel, interrupt.getChannel());
            assertSame(input, interrupt.getResource());
            assertTrue(interrupt.isRead());
            assertNotSame(Thread.currentThread(), interrupt.getThread());
            unblock.countDown();
            assertTrue(finished.await(3, TimeUnit.SECONDS));
        } finally {
            unblock.countDown();
        }
        assertEquals(0, delivered.get());
    }

    @Test
    void idleNotificationDoesNotCancelTheNextRead() throws Exception {
        this.config.setSoReadTimeoutMs(80);
        var idle = new CompletableFuture<Throwable>();
        var data = new CompletableFuture<Integer>();
        PipedInputStream input = new PipedInputStream();
        try (input; var output = new PipedOutputStream(input); NetManager manager = new NetManager()) {
            manager.subscribe(PlayLoad::isInbound, message -> {
                if (message.getError() != null) {
                    idle.complete(message.getError());
                } else if (message.getData() instanceof ByteBuf bytes) {
                    data.complete(bytes.readableBytes());
                    bytes.release();
                }
            });
            NetChannel channel = manager.connectSync(new StreamSocketAddress(input, null), ctx -> {
            }, this.config);
            assertInstanceOf(SoReadTimeoutException.class, idle.get(3, TimeUnit.SECONDS));
            assertFalse(channel.isClose());
            output.write(17);
            output.flush();
            assertEquals(1, data.get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void blockedWriteTimeoutInterruptsTheRightResource() throws Exception {
        this.config.setSoWriteTimeoutMs(300);
        var stopped = new CompletableFuture<StreamInterruptContext>();
        this.config.setOnInterrupt(stopped::complete);
        PipedInputStream input = new PipedInputStream(1);
        try (NetManager manager = new NetManager(); input; var output = new PipedOutputStream(input)) {
            NetChannel channel = manager.connectSync(new StreamSocketAddress(null, output), ctx -> {
            }, this.config);
            var write = channel.sendData(ByteBuf.wrap(new byte[16]));
            var failure = assertThrows(ExecutionException.class, () -> write.get(3, TimeUnit.SECONDS));
            assertInstanceOf(SoWriteTimeoutException.class, failure.getCause());
            var hook = stopped.get(2, TimeUnit.SECONDS);
            assertSame(output, hook.getResource());
            assertFalse(hook.isRead());
            assertTrue(channel.isClose());
        }
    }

    @Test
    void closingOutputSendsEofButStillAcceptsInput() throws Exception {
        var data = new CompletableFuture<Integer>();
        var source = new PipedInputStream();
        var peer = new PipedInputStream();
        try (source; peer; var sink = new PipedOutputStream(peer); var fromPeer = new PipedOutputStream(source); NetManager manager = new NetManager()) {
            NetChannel channel = manager.connectSync(new StreamSocketAddress(source, sink), ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf bytes = src.takeMessage();
                    data.complete(bytes.readableBytes());
                    bytes.release();
                }
                return ProtoStatus.Next;
            }), this.config);
            channel.shutdownOutput().get(3, TimeUnit.SECONDS);
            assertEquals(-1, peer.read());
            fromPeer.write(7);
            fromPeer.flush();
            assertEquals(1, data.get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void pausedReaderResumesInOrderAndDoesNotBlockOtherChannels() throws Exception {
        byte[] payload = new byte[32771];
        new Random(73).nextBytes(payload);
        var input = new ByteArrayInputStream(payload);
        var received = new ByteArrayOutputStream();
        var sink = new ByteArrayOutputStream();
        var paused = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var done = new CompletableFuture<Void>();
        var settings = new NetConfig();
        settings.setPendingEventLimit(2);
        settings.setTaskThreads(4);
        this.config.setSoRcvBuf(127);
        this.config.setSoSndBuf(113);
        try (NetManager manager = new NetManager(settings)) {
            manager.subscribe(PlayLoad::isInbound, p -> {
                if (p.getError() != null) {
                    done.completeExceptionally(p.getError());
                } else if (p.getData() instanceof ByteBuf data) {
                    try {
                        paused.countDown();
                        if (!resume.await(6, TimeUnit.SECONDS)) {
                            done.completeExceptionally(new TimeoutException("consumer stalled"));
                            return;
                        }
                        received.writeBytes(data.asByteArray());
                        if (received.size() >= payload.length) {
                            done.complete(null);
                        }
                    } catch (InterruptedException e) {
                        done.completeExceptionally(e);
                        Thread.currentThread().interrupt();
                    } finally {
                        data.release();
                    }
                }
            });
            var reader = manager.connectSync(new StreamSocketAddress(input, null), ctx -> {
            }, this.config);
            try {
                assertTrue(paused.await(3, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!reader.isReadBackpressured() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(reader.isReadBackpressured());
                int remaining = input.available();
                assertTrue(remaining > 0);
                var writer = manager.connectSync(new StreamSocketAddress(null, sink), ctx -> {
                }, this.config);
                var first = writer.sendData(ByteBuf.wrap(payload));
                var last = writer.sendData(ByteBuf.wrap(new byte[] { 42 }));
                writer.close().get(3, TimeUnit.SECONDS);
                first.get(1, TimeUnit.SECONDS);
                last.get(1, TimeUnit.SECONDS);
                assertEquals(payload.length + 1, writer.getSndBytes());
                byte[] expected = java.util.Arrays.copyOf(payload, payload.length + 1);
                expected[payload.length] = 42;
                assertArrayEquals(expected, sink.toByteArray());
                assertEquals(remaining, input.available());
            } finally {
                resume.countDown();
            }
            done.get(3, TimeUnit.SECONDS);
            reader.close().get(3, TimeUnit.SECONDS);
            assertEquals(payload.length, reader.getRcvBytes());
            assertArrayEquals(payload, received.toByteArray());
        }
    }

    @Test
    void rejectMissingDirectionsAndBind() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new StreamSocketAddress(null, null));
        try (NetManager manager = new NetManager()) {
            var address = new StreamSocketAddress(InputStream.nullInputStream(), null);
            assertThrows(UnsupportedOperationException.class, () -> manager.bind(address, ctx -> {
            }, this.config));
        }
    }
}
