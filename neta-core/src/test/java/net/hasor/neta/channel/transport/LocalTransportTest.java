/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.process.ProcessChannel;
import net.hasor.neta.channel.transport.process.ProcessSoConfig;
import net.hasor.neta.channel.transport.process.ProcessSocketAddress;
import net.hasor.neta.channel.transport.stream.StreamSoConfig;
import net.hasor.neta.channel.transport.stream.StreamSocketAddress;
import net.hasor.neta.channel.transport.unix.UnixSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class LocalTransportTest {
    private final CountDownLatch reading     = new CountDownLatch(1);
    private final CountDownLatch interrupted = new CountDownLatch(1);

    @Test
    @EnabledOnOs({ OS.LINUX, OS.MAC })
    void shutdownRacingWithCloseNowReleasesAllThreeTransports(@TempDir Path directory) throws Exception {
        var workers = Executors.newFixedThreadPool(4);
        var address = UnixDomainSocketAddress.of(directory.resolve("server"));
        var local = UnixDomainSocketAddress.of(directory.resolve("client"));
        try (var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(address);
            var manager = new NetManager();
            List<NetChannel> channels;
            var closing = new ArrayList<Future<?>>();
            var closed = new ConcurrentHashMap<Long, Integer>();
            var gate = new CyclicBarrier(4);
            ProcessChannel child;
            List<Future<?>> sends;
            ByteBuf stdin;
            ByteBuf packet;
            try (manager) {
                // 读操作阻塞在调用方线程，子进程和 Unix 对端都不读取数据。
                var streamConfig = new StreamSoConfig(workers);
                streamConfig.setOnInterrupt(ctx -> this.interrupted.countDown());
                var stream = manager.connectSync(new StreamSocketAddress(this.input(), null), ctx -> {
                }, streamConfig);
                assertTrue(this.reading.await(3, TimeUnit.SECONDS));
                var command = new ProcessSocketAddress("/bin/sleep", "30");
                child = (ProcessChannel) manager.connectSync(command, ctx -> {
                }, new ProcessSoConfig());
                var unixConfig = new UnixSoConfig();
                unixConfig.setLocalAddress(local);
                var unix = manager.connectSync(address, ctx -> {
                }, unixConfig);
                channels = List.of(stream, child, unix);
                stdin = ByteBuf.wrap(new byte[2 * 1024 * 1024]);
                packet = ByteBuf.wrap(new byte[2 * 1024 * 1024]);
                sends = List.of(child.sendData(stdin), unix.sendData(packet));
                assertFalse(sends.get(0).isDone());
                assertFalse(sends.get(1).isDone());

                // 同时触发三个通道的强制关闭和管理器关闭。
                for (var channel : channels) {
                    channel.onClose(c -> closed.merge(channel.getChannelId(), 1, Integer::sum));
                    closing.add(workers.submit(() -> {
                        gate.await(3, TimeUnit.SECONDS);
                        channel.closeNow();
                        return null;
                    }));
                }
                gate.await(3, TimeUnit.SECONDS);
            }
            for (var task : closing) {
                task.get(5, TimeUnit.SECONDS);
            }
            for (var channel : channels) {
                assertTrue(channel.isClose());
                assertNull(manager.findChannel(channel.getChannelId()));
                assertEquals(1, closed.get(channel.getChannelId()));
                assertEquals(0, channel.getPendingSendBytes());
            }
            for (var send : sends) {
                assertThrows(ExecutionException.class, () -> send.get(3, TimeUnit.SECONDS));
            }
            assertEquals(0, stdin.refCnt());
            assertEquals(0, packet.refCnt());
            assertTrue(this.interrupted.await(3, TimeUnit.SECONDS));
            assertFalse(Files.exists(local.getPath()));
            assertTrue(Files.exists(address.getPath()));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (ProcessHandle.of(child.getPid()).isPresent() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(ProcessHandle.of(child.getPid()).isEmpty());
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private InputStream input() {
        return new InputStream() {
            @Override
            public int read() throws InterruptedIOException {
                reading.countDown();
                try {
                    interrupted.await(10, TimeUnit.SECONDS);
                    return -1;
                } catch (InterruptedException e) {
                    throw new InterruptedIOException();
                }
            }
        };
    }
}
