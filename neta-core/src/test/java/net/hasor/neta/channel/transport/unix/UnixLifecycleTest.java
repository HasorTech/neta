/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class UnixLifecycleTest {
    @TempDir
    Path directory;
    private final UnixSoConfig     client = new UnixSoConfig();
    private final ProtoInitializer empty  = ctx -> {
    };

    private UnixDomainSocketAddress address(String name) {
        return UnixDomainSocketAddress.of(this.directory.resolve(name));
    }

    private void awaitUnlink(Path path) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (Files.exists(path) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertFalse(Files.exists(path), path.toString());
    }

    @ParameterizedTest
    @EnumSource(UnixSocketType.class)
    void failedConnectUnlinksOnlyOwnedPathAndAllowsRetry(UnixSocketType type) throws Exception {
        Assumptions.assumeTrue(type.isSupported());
        var endpoint = this.address("server");
        var local = this.address("client");
        this.client.setType(type);
        this.client.setLocalAddress(local);
        var server = new UnixSoConfig();
        server.setType(type);
        try (var manager = new NetManager()) {
            assertThrows(IOException.class, () -> manager.connectSync(endpoint, this.empty, this.client));
            this.awaitUnlink(local.getPath());
            var listener = manager.bind(endpoint, this.empty, server);
            var connected = manager.connectSync(endpoint, this.empty, this.client);
            assertEquals(local, connected.getLocalAddr());
            assertThrows(IOException.class, () -> manager.connectSync(endpoint, this.empty, this.client));
            assertTrue(Files.exists(local.getPath()));
            assertTrue(Files.exists(endpoint.getPath()));
            assertSame(listener, manager.findListen(endpoint));
            connected.closeNow();
            this.awaitUnlink(local.getPath());
        }
    }

    @ParameterizedTest
    @EnumSource(UnixSocketType.class)
    void failedPipelineConstructionReleasesClientPath(UnixSocketType type) throws Exception {
        Assumptions.assumeTrue(type.isSupported());
        var endpoint = this.address("server");
        var local = this.address("client");
        this.client.setType(type);
        this.client.setLocalAddress(local);
        var server = new UnixSoConfig();
        server.setType(type);
        try (var manager = new NetManager()) {
            manager.bind(endpoint, this.empty, server);
            var failure = new IllegalStateException("invalid client pipeline");
            var pending = manager.connectAsync(endpoint, ctx -> {
                throw failure;
            }, this.client);
            var error = assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
            assertSame(failure, error.getCause());
            this.awaitUnlink(local.getPath());
            assertTrue(Files.exists(endpoint.getPath()));
        }
    }

    @Test
    @EnabledOnOs({ OS.LINUX, OS.MAC })
    void closingOldListenerNeverUnlinksReplacementAtSamePath() throws Exception {
        var endpoint = this.address("replace");
        try (var manager = new NetManager(); var replacement = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            var original = manager.bind(endpoint, this.empty, new UnixSoConfig());
            Files.delete(endpoint.getPath());
            replacement.bind(endpoint);
            original.close().get(3, TimeUnit.SECONDS);
            assertNull(manager.findListen(endpoint));
            try (var client = SocketChannel.open(endpoint); var peer = replacement.accept()) {
                assertTrue(client.isConnected());
                assertTrue(peer.isConnected());
            }
        }
    }

    @ParameterizedTest
    @EnabledOnOs(OS.LINUX)
    @ValueSource(strings = { "cancel", "timeout", "retry" })
    void fullAcceptQueueDoesNotLeakOrActivateCancelledClients(String action) throws Exception {
        var endpoint = this.address("busy");
        var local = this.address("client");
        var activations = new AtomicInteger();
        this.client.setLocalAddress(local);
        this.client.setConnectTimeoutMs(action.equals("timeout") ? 300 : 5000);
        try (var manager = new NetManager(); var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            // Linux 的 Unix 监听队列允许 backlog + 1 个待 accept 连接。
            server.bind(endpoint, 1);
            try (var first = SocketChannel.open(endpoint); var second = SocketChannel.open(endpoint)) {
                var pending = manager.connectAsync(endpoint, ctx -> activations.incrementAndGet(), this.client);
                assertTrue(Files.exists(local.getPath()));
                assertThrows(TimeoutException.class, () -> pending.get(60, TimeUnit.MILLISECONDS));
                if (action.equals("retry")) {
                    try (var accepted = server.accept()) {
                        var channel = pending.get(3, TimeUnit.SECONDS);
                        assertEquals(1, activations.get());
                        assertEquals(local, channel.getLocalAddr());
                        channel.closeNow();
                    }
                } else if (action.equals("cancel")) {
                    assertTrue(pending.cancel(false));
                    assertTrue(pending.isCancelled());
                } else {
                    var failed = assertThrows(ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
                    assertInstanceOf(SoConnectTimeoutException.class, failed.getCause());
                }
                this.awaitUnlink(local.getPath());
            }
        }
        assertEquals(action.equals("retry") ? 1 : 0, activations.get());
    }

    @Test
    void stalledPeerResumesPartialWritesAndGracefulCloseDrainsInOrder() throws Exception {
        var endpoint = this.address("slow");
        byte[] bytes = new byte[4 * 1024 * 1024];
        new Random(13579).nextBytes(bytes);
        try (var manager = new NetManager(); var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(endpoint);
            NetChannel channel = manager.connectSync(endpoint, this.empty, this.client);
            try (var peer = server.accept()) {
                ByteBuf head = ByteBuf.wrap(bytes);
                ByteBuf tail = ByteBuf.wrap(new byte[] { 7 });
                var first = channel.sendData(head);
                var second = channel.sendData(tail);
                assertThrows(TimeoutException.class, () -> first.get(100, TimeUnit.MILLISECONDS));
                assertFalse(second.isDone());
                assertEquals(bytes.length + 1, channel.getPendingSendBytes());
                var close = channel.close();
                var input = Channels.newInputStream(peer);
                assertArrayEquals(bytes, input.readNBytes(bytes.length));
                assertEquals(7, input.read());
                assertEquals(-1, input.read());
                peer.shutdownOutput();
                first.get(3, TimeUnit.SECONDS);
                second.get(3, TimeUnit.SECONDS);
                close.get(3, TimeUnit.SECONDS);
                assertEquals(bytes.length + 1, channel.getSndBytes());
                assertEquals(0, channel.getPendingSendBytes());
                assertEquals(0, head.refCnt());
                assertEquals(0, tail.refCnt());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "peer", "timeout", "abort" })
    void stalledWriteFailsAndReleasesTheEntireQueue(String action) throws Exception {
        var endpoint = this.address("slow");
        if (action.equals("timeout")) {
            this.client.setSoWriteTimeoutMs(300);
        }
        try (var manager = new NetManager(); var server = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            server.bind(endpoint);
            NetChannel channel = manager.connectSync(endpoint, this.empty, this.client);
            try (var peer = server.accept()) {
                ByteBuf head = ByteBuf.wrap(new byte[4 * 1024 * 1024]);
                ByteBuf tail = ByteBuf.wrap(new byte[1]);
                var first = channel.sendData(head);
                var last = channel.sendData(tail);
                assertThrows(TimeoutException.class, () -> first.get(80, TimeUnit.MILLISECONDS));
                if (action.equals("peer")) {
                    peer.close();
                } else if (action.equals("abort")) {
                    channel.closeNow();
                }
                var failed = assertThrows(ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS));
                if (action.equals("timeout")) {
                    assertInstanceOf(SoWriteTimeoutException.class, failed.getCause());
                }
                assertThrows(ExecutionException.class, () -> last.get(3, TimeUnit.SECONDS));
                channel.close().get(3, TimeUnit.SECONDS);
                assertEquals(0, channel.getPendingSendBytes());
                assertEquals(0, head.refCnt());
                assertEquals(0, tail.refCnt());
            }
        }
    }
}
