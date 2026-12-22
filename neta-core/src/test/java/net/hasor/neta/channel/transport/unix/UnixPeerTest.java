/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.ByteArrayOutputStream;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class UnixPeerTest {
    @TempDir
    Path directory;
    private final BlockingQueue<NetChannel> accepted = new LinkedBlockingQueue<>();
    private final ProtoInitializer          echo     = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
        while (src.hasMore()) {
            this.accepted.add((NetChannel) c.getChannel());
            c.sendData(src.takeMessage());
        }
        return ProtoStatus.Next;
    });

    private UnixSoConfig config(UnixSocketType type) {
        Assumptions.assumeTrue(type.isSupported());
        var config = new UnixSoConfig();
        config.setType(type);
        return config;
    }

    private NetChannel client(NetManager manager, UnixDomainSocketAddress endpoint, UnixSocketType type, String name, BlockingQueue<Integer> replies) throws Exception {
        var config = this.config(type);
        config.setLocalAddress(UnixDomainSocketAddress.of(this.directory.resolve(name)));
        return manager.connectSync(endpoint, ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
            while (src.hasMore()) {
                ByteBuf data = src.takeMessage();
                try {
                    for (byte value : data.asByteArray()) {
                        replies.add(Byte.toUnsignedInt(value));
                    }
                } finally {
                    data.release();
                }
            }
            return ProtoStatus.Next;
        }), config);
    }

    @ParameterizedTest
    @EnumSource(UnixSocketType.class)
    void concurrentClientsHaveIsolatedRepliesAndIndependentLifetimes(UnixSocketType type) throws Exception {
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("service"));
        var left = new LinkedBlockingQueue<Integer>();
        var right = new LinkedBlockingQueue<Integer>();
        try (var manager = new NetManager()) {
            var listener = manager.bind(endpoint, this.echo, this.config(type));
            var first = this.client(manager, endpoint, type, "left", left);
            var second = this.client(manager, endpoint, type, "right", right);
            var a = first.sendData(ByteBuf.wrap(new byte[] { 11 }));
            var b = second.sendData(ByteBuf.wrap(new byte[] { 22 }));
            a.get(3, TimeUnit.SECONDS);
            b.get(3, TimeUnit.SECONDS);
            assertEquals(11, left.poll(3, TimeUnit.SECONDS));
            assertEquals(22, right.poll(3, TimeUnit.SECONDS));
            NetChannel one = this.accepted.poll(3, TimeUnit.SECONDS);
            NetChannel two = this.accepted.poll(3, TimeUnit.SECONDS);
            assertNotNull(one);
            assertNotNull(two);
            assertNotEquals(one.getChannelId(), two.getChannelId());
            assertSame(listener, one.getListen());
            assertSame(listener, two.getListen());
            NetChannel firstPeer = first.getLocalAddr().equals(one.getRemoteAddr()) ? one : two;
            NetChannel secondPeer = firstPeer == one ? two : one;
            assertEquals(first.getLocalAddr(), firstPeer.getRemoteAddr());
            assertEquals(second.getLocalAddr(), secondPeer.getRemoteAddr());

            firstPeer.closeNow();
            first.closeNow();
            second.sendData(ByteBuf.wrap(new byte[] { 33 })).get(3, TimeUnit.SECONDS);
            assertEquals(33, right.poll(3, TimeUnit.SECONDS));
            assertSame(secondPeer, this.accepted.poll(3, TimeUnit.SECONDS));
            assertTrue(left.isEmpty());
            assertFalse(Files.exists(this.directory.resolve("left")));
            assertTrue(Files.exists(this.directory.resolve("right")));
            assertTrue(Files.exists(endpoint.getPath()));
        }
        assertFalse(Files.exists(this.directory.resolve("right")));
        assertFalse(Files.exists(endpoint.getPath()));
    }

    @ParameterizedTest
    @EnumSource(value = UnixSocketType.class, names = { "STREAM", "SEQPACKET" })
    void outputEofFollowsQueuedWritesAndPeerCanStillReply(UnixSocketType type) throws Exception {
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("half"));
        var replies = new LinkedBlockingQueue<Integer>();
        var eof = new CompletableFuture<NetChannel>();
        try (var manager = new NetManager()) {
            manager.subscribeEvent(p -> p.getEvent().getEventType() == SoInputCloseEvent.class, p -> eof.complete((NetChannel) p.getSource()));
            manager.bind(endpoint, this.echo, this.config(type));
            var client = this.client(manager, endpoint, type, "client", replies);
            var write = client.sendData(ByteBuf.wrap(new byte[] { 7 }));
            client.shutdownOutput().get(3, TimeUnit.SECONDS);
            write.get(3, TimeUnit.SECONDS);
            assertEquals(7, replies.poll(3, TimeUnit.SECONDS));
            var server = eof.get(3, TimeUnit.SECONDS);
            assertSame(this.accepted.poll(3, TimeUnit.SECONDS), server);
            assertTrue(server.isInputClosed());
            assertFalse(server.isOutputClosed());
            assertTrue(client.isOutputClosed());
            assertFalse(client.isInputClosed());
            server.sendData(ByteBuf.wrap(new byte[] { 8 })).get(3, TimeUnit.SECONDS);
            server.shutdownOutput().get(3, TimeUnit.SECONDS);
            assertEquals(8, replies.poll(3, TimeUnit.SECONDS));
            client.close().get(3, TimeUnit.SECONDS);
            server.close().get(3, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @EnumSource(value = UnixSocketType.class, names = { "STREAM", "SEQPACKET" })
    void localInputShutdownKeepsOutputUsable(UnixSocketType type) throws Exception {
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("half"));
        var received = new CompletableFuture<Integer>();
        try (var manager = new NetManager()) {
            manager.subscribe(PlayLoad::isInbound, p -> {
                if (p.getData() instanceof ByteBuf data) {
                    received.complete(data.readableBytes());
                    data.release();
                }
            });
            manager.bind(endpoint, ctx -> {
            }, this.config(type));
            var client = manager.connectSync(endpoint, ctx -> {
            }, this.config(type));
            client.shutdownInput().get(3, TimeUnit.SECONDS);
            assertTrue(client.isInputClosed());
            assertFalse(client.isOutputClosed());
            client.sendData(ByteBuf.wrap(new byte[1])).get(3, TimeUnit.SECONDS);
            assertEquals(1, received.get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void closingDatagramPeerDuringCopyNeverSendsThroughSharedListener() throws Exception {
        var type = UnixSocketType.DATAGRAM;
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("service"));
        var replies = new LinkedBlockingQueue<Integer>();
        try (var manager = new NetManager()) {
            manager.bind(endpoint, this.echo, this.config(type));
            var client = this.client(manager, endpoint, type, "client", replies);
            client.sendData(ByteBuf.wrap(new byte[] { 1 })).get(3, TimeUnit.SECONDS);
            assertEquals(1, replies.poll(3, TimeUnit.SECONDS));
            var peer = this.accepted.poll(3, TimeUnit.SECONDS);
            assertNotNull(peer);

            // Close after copying the payload, before the native write can use the listener's descriptor.
            var data = new ByteBufProxy(ByteBuf.wrap(new byte[] { 2 })) {
                @Override
                public int readBuffer(ByteBuffer dst) {
                    int count = super.readBuffer(dst);
                    peer.closeNow();
                    return count;
                }
            };
            var send = peer.sendData(data);
            assertThrows(ExecutionException.class, () -> send.get(3, TimeUnit.SECONDS));
            assertNull(replies.poll(200, TimeUnit.MILLISECONDS));
            assertEquals(0, data.refCnt());
            assertEquals(0, peer.getPendingSendBytes());

            client.sendData(ByteBuf.wrap(new byte[] { 3 })).get(3, TimeUnit.SECONDS);
            assertEquals(3, replies.poll(3, TimeUnit.SECONDS));
            var replacement = this.accepted.poll(3, TimeUnit.SECONDS);
            assertNotNull(replacement);
            assertNotSame(peer, replacement);
        }
    }

    @Test
    void rejectedFirstDatagramCanRetryOnTheSameListenerAndPath() throws Exception {
        var type = UnixSocketType.DATAGRAM;
        var attempts = new AtomicInteger();
        var rejected = new CountDownLatch(1);
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("retry"));
        var replies = new LinkedBlockingQueue<Integer>();
        try (var manager = new NetManager()) {
            manager.bind(endpoint, ctx -> {
                if (attempts.incrementAndGet() == 1) {
                    rejected.countDown();
                    throw new IllegalStateException("rejected first peer");
                }
                this.echo.config(ctx);
            }, this.config(type));
            var client = this.client(manager, endpoint, type, "client", replies);
            client.sendData(ByteBuf.wrap(new byte[] { 3 })).get(3, TimeUnit.SECONDS);
            assertTrue(rejected.await(3, TimeUnit.SECONDS));
            client.sendData(ByteBuf.wrap(new byte[] { 4 })).get(3, TimeUnit.SECONDS);
            assertEquals(4, replies.poll(3, TimeUnit.SECONDS));
            assertEquals(2, attempts.get());
        }
    }

    @ParameterizedTest
    @EnumSource(UnixSocketType.class)
    void pausedReceiverResumesWithoutAnotherWriteOrMissingData(UnixSocketType type) throws Exception {
        var settings = new NetConfig();
        settings.setPendingEventLimit(1);
        settings.setTaskThreads(4);
        var started = new CompletableFuture<NetChannel>();
        var resume = new CountDownLatch(1);
        var done = new CompletableFuture<byte[]>();
        var received = new ByteArrayOutputStream();
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("pressure"));
        byte[] expected = new byte[64];
        try (var manager = new NetManager(settings)) {
            manager.subscribe(PlayLoad::isInbound, p -> {
                if (p.getError() != null) {
                    done.completeExceptionally(p.getError());
                } else if (p.getData() instanceof ByteBuf bytes) {
                    try {
                        started.complete((NetChannel) p.getSource());
                        if (!resume.await(6, TimeUnit.SECONDS)) {
                            done.completeExceptionally(new TimeoutException("consumer stalled"));
                            return;
                        }
                        received.writeBytes(bytes.asByteArray());
                        if (received.size() >= expected.length) {
                            done.complete(received.toByteArray());
                        }
                    } catch (InterruptedException error) {
                        done.completeExceptionally(error);
                        Thread.currentThread().interrupt();
                    } finally {
                        bytes.release();
                    }
                }
            });
            manager.bind(endpoint, ctx -> {
            }, this.config(type));
            var client = manager.connectSync(endpoint, ctx -> {
            }, this.config(type));
            client.sendData(ByteBuf.wrap(new byte[] { 0 })).get(3, TimeUnit.SECONDS);
            NetChannel server = started.get(3, TimeUnit.SECONDS);
            try {
                client.sendData(ByteBuf.wrap(new byte[] { 1 })).get(3, TimeUnit.SECONDS);
                expected[1] = 1;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!server.isReadBackpressured() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(server.isReadBackpressured());
                for (int i = 2; i < expected.length; i++) {
                    expected[i] = (byte) i;
                    client.sendData(ByteBuf.wrap(new byte[] { (byte) i }));
                }
                assertEquals(2, server.getRcvBytes());
                assertFalse(done.isDone());
            } finally {
                resume.countDown();
            }
            assertArrayEquals(expected, done.get(5, TimeUnit.SECONDS));
            assertEquals(expected.length, server.getRcvBytes());
        }
    }

    @Test
    void datagramHalfCloseIsRejectedWithoutAffectingPeer() throws Exception {
        var type = UnixSocketType.DATAGRAM;
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("packet"));
        var replies = new LinkedBlockingQueue<Integer>();
        try (var manager = new NetManager()) {
            manager.bind(endpoint, this.echo, this.config(type));
            var channel = this.client(manager, endpoint, type, "client", replies);
            assertInstanceOf(UnsupportedOperationException.class, channel.shutdownInput().getCause());
            assertInstanceOf(UnsupportedOperationException.class, channel.shutdownOutput().getCause());
            channel.sendData(ByteBuf.wrap(new byte[] { 42 })).get(3, TimeUnit.SECONDS);
            assertEquals(42, replies.poll(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void oversizedDatagramIsDroppedAndNextPacketIsIntact() throws Exception {
        var type = UnixSocketType.DATAGRAM;
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("packet"));
        var replies = new LinkedBlockingQueue<Integer>();
        var server = this.config(type);
        server.setMaxPacketBytes(8);
        try (var manager = new NetManager()) {
            manager.bind(endpoint, this.echo, server);
            var client = this.client(manager, endpoint, type, "client", replies);
            client.sendData(ByteBuf.wrap(new byte[9])).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[] { 99 })).get(3, TimeUnit.SECONDS);
            assertEquals(99, replies.poll(3, TimeUnit.SECONDS));
            assertEquals(1, this.accepted.size());
        }
    }

    @Test
    void oversizedSeqpacketClosesOnlyOffendingConnection() throws Exception {
        var type = UnixSocketType.SEQPACKET;
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("packet"));
        var replies = new LinkedBlockingQueue<Integer>();
        var server = this.config(type);
        server.setMaxPacketBytes(8);
        var failure = new CompletableFuture<PlayLoad>();
        try (var manager = new NetManager()) {
            manager.subscribe(p -> p.isInbound() && !p.isSuccess(), failure::complete);
            manager.bind(endpoint, this.echo, server);
            var client = this.client(manager, endpoint, type, "client", replies);
            client.sendData(ByteBuf.wrap(new byte[9])).get(3, TimeUnit.SECONDS);
            var error = failure.get(3, TimeUnit.SECONDS);
            assertInstanceOf(SoRcvException.class, error.getError());
            assertEquals(client.getLocalAddr(), error.getSource().getRemoteAddr());
            var closed = new CountDownLatch(1);
            error.getSource().onClose(c -> closed.countDown());
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertTrue(this.accepted.isEmpty());
            var other = this.client(manager, endpoint, type, "other", replies);
            other.sendData(ByteBuf.wrap(new byte[] { 99 })).get(3, TimeUnit.SECONDS);
            assertEquals(99, replies.poll(3, TimeUnit.SECONDS));
        }
    }
}
