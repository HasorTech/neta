/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class NetChannelSendWorkerTest {
    @Test
    void twoSubmissionsAfterResponseWakeBothWorkers() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        try (NetManager manager = new NetManager(config); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), stack -> {
            }, TcpProvider.newConfig());
            LinkedBlockingQueue<Integer> responses = new LinkedBlockingQueue<>();
            channel.subscribe(PlayLoad::isInbound, event -> {
                ByteBuf data = (ByteBuf) event.getData();
                try {
                    responses.add(data.readableBytes());
                } finally {
                    data.release();
                }
            });
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                for (int i = 0; i < 64; i++) {
                    channel.sendData(ByteBuf.wrap(new byte[] { 42 }));
                    assertEquals(42, peer.getInputStream().read());
                    peer.getOutputStream().write(42);
                    assertEquals(1, responses.poll(2, TimeUnit.SECONDS));

                    // 两次提交共用一个任务对象，轮询线程只能代替其中一次唤醒。
                    CountDownLatch started = new CountDownLatch(2);
                    CompletableFuture<Void> release = new CompletableFuture<>();
                    Runnable task = () -> {
                        started.countDown();
                        release.join();
                    };
                    try {
                        assertTrue(channel.soContext.dispatchSend(channel, task));
                        assertTrue(channel.soContext.dispatchSend(channel, task));
                        assertTrue(started.await(2, TimeUnit.SECONDS));
                    } finally {
                        release.complete(null);
                    }
                }
            }
        }
    }

    @Test
    void externalSendAndFlushHandOffToWorkerAndDrainBeforeFin() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        config.setThreadFactory((loader, name) -> task -> new Thread(task, "custom"));
        try (NetManager manager = new NetManager(config); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            SoContextService context = (SoContextService) manager.getContext();
            LinkedBlockingQueue<Thread> encoding = new LinkedBlockingQueue<>();
            ProtoHandler<Integer, ByteBuf> encoder = (ctx, src, dst) -> {
                encoding.add(Thread.currentThread());
                while (src.hasMore()) {
                    dst.offerMessage(ByteBuf.wrap(new byte[] { src.takeMessage().byteValue() }));
                }
                return ProtoStatus.Next;
            };
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> ctx.addLastEncoder("wire", encoder), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                encoding.clear();
                CompletableFuture<Thread> started = new CompletableFuture<>();
                CompletableFuture<Void> resume = new CompletableFuture<>();
                assertTrue(context.dispatchSend(channel, () -> {
                    started.complete(Thread.currentThread());
                    resume.orTimeout(6, TimeUnit.SECONDS).join();
                    channel.sendData(4);
                }));
                Thread worker = started.get(3, TimeUnit.SECONDS);
                try {
                    var first = channel.sendData(1);
                    var second = context.getIoExecutor().submit(() -> channel.sendData(new Object[] { 2, 3 })).get(3, TimeUnit.SECONDS);
                    var flush = channel.flush();
                    assertTrue(encoding.isEmpty());
                    assertFalse(first.isDone());
                    assertFalse(second.isDone());
                    assertFalse(flush.isDone());
                    resume.complete(null);
                    first.get(3, TimeUnit.SECONDS);
                    second.get(3, TimeUnit.SECONDS);
                    flush.get(3, TimeUnit.SECONDS);
                    assertArrayEquals(new byte[] { 1, 2, 3, 4 }, peer.getInputStream().readNBytes(4));
                    for (int i = 0; i < 4; i++) {
                        assertSame(worker, encoding.poll(3, TimeUnit.SECONDS));
                    }
                    var last = channel.sendData(5);
                    var shutdown = channel.shutdownOutput();
                    last.get(3, TimeUnit.SECONDS);
                    shutdown.get(3, TimeUnit.SECONDS);
                    assertEquals(5, peer.getInputStream().read());
                    assertEquals(-1, peer.getInputStream().read());
                } finally {
                    resume.complete(null);
                }
            }
        }
    }

    @Test
    void blockedEncoderAllowsMoreSubmissionsAndGracefulCloseDrainsEveryBatch() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        try (NetManager manager = new NetManager(config); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            ProtoHandler<Integer, ByteBuf> encoder = (ctx, src, dst) -> {
                while (src.hasMore()) {
                    if (entered.complete(null)) {
                        resume.orTimeout(6, TimeUnit.SECONDS).join();
                    }
                    dst.offerMessage(ByteBuf.wrap(new byte[] { src.takeMessage().byteValue() }));
                }
                return ProtoStatus.Next;
            };
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> ctx.addLastEncoder("wire", encoder), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                byte[] expected = new byte[160];
                var first = channel.sendData(0);
                entered.get(3, TimeUnit.SECONDS);
                for (int i = 1; i < expected.length; i++) {
                    expected[i] = (byte) i;
                    channel.sendData(i);
                }
                assertFalse(first.isDone());
                resume.complete(null);
                var closed = channel.close();
                assertArrayEquals(expected, peer.getInputStream().readNBytes(expected.length));
                assertEquals(-1, peer.getInputStream().read());
                peer.shutdownOutput();
                closed.get(3, TimeUnit.SECONDS);
            } finally {
                resume.complete(null);
            }
        }
    }

    @Test
    void immediateCloseReleasesUnencodedInputWhileWorkerIsBusy() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        try (NetManager manager = new NetManager(config); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> {
            }, TcpProvider.newConfig());
            CompletableFuture<Void> resume = new CompletableFuture<>();
            try (Socket peer = server.accept()) {
                CompletableFuture<Void> started = new CompletableFuture<>();
                assertTrue(channel.soContext.dispatchSend(channel, () -> {
                    started.complete(null);
                    resume.orTimeout(6, TimeUnit.SECONDS).join();
                }));
                started.get(3, TimeUnit.SECONDS);
                ByteBuf input = ByteBuf.wrap(new byte[] { 42 });
                var sent = channel.sendData(input);
                channel.closeNow();
                assertInstanceOf(SoCloseException.class, sent.getCause());
                assertTrue(input.isFree());
                peer.setSoTimeout(3000);
                assertEquals(-1, peer.getInputStream().read());
            } finally {
                resume.complete(null);
            }
        }
    }
}
