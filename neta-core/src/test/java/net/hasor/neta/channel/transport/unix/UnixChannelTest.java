/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class UnixChannelTest {
    @TempDir
    Path directory;
    private final UnixSoConfig     config = new UnixSoConfig();
    private final ProtoInitializer echo   = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
        while (src.hasMore()) {
            c.sendData(src.takeMessage());
        }
        return ProtoStatus.Next;
    });

    @ParameterizedTest
    @EnumSource(UnixSocketType.class)
    void roundTripAndRemoveSocket(UnixSocketType type) throws Exception {
        Assumptions.assumeTrue(type.isSupported());
        this.config.setType(type);
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("echo"));
        try (NetManager manager = new NetManager()) {
            NetListen listen = manager.bind(endpoint, this.echo, this.config);
            assertSame(listen, manager.findListen(endpoint));
            BlockingQueue<String> replies = new LinkedBlockingQueue<>();
            NetChannel client = manager.connectSync(endpoint, ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf data = src.takeMessage();
                    replies.add(new String(data.asByteArray()));
                    data.release();
                }
                return ProtoStatus.Next;
            }), this.config);
            assertInstanceOf(UnixChannel.class, client);
            for (String value : new String[] { "hello", "again" }) {
                client.sendData(ByteBuf.wrap(value.getBytes())).get(3, TimeUnit.SECONDS);
                assertEquals(value, replies.poll(3, TimeUnit.SECONDS));
            }
            var local = (UnixDomainSocketAddress) client.getLocalAddr();
            client.closeNow();
            if (type == UnixSocketType.DATAGRAM) {
                assertFalse(Files.exists(local.getPath()));
            }
            listen.close().get(3, TimeUnit.SECONDS);
            assertFalse(Files.exists(endpoint.getPath()));
        }
    }

    @Test
    void jdkPeerHalfCloseAndSuspend() throws Exception {
        var address = UnixDomainSocketAddress.of(this.directory.resolve("peer"));
        try (NetManager manager = new NetManager()) {
            NetListen listen = manager.bind(address, this.echo, this.config);
            listen.suspend();
            try (SocketChannel refused = SocketChannel.open(address)) {
                assertEquals(-1, refused.read(ByteBuffer.allocate(1)));
            }
            listen.resume();
            try (SocketChannel socket = SocketChannel.open(address)) {
                socket.write(ByteBuffer.wrap("abc".getBytes()));
                socket.shutdownOutput();
                ByteBuffer data = ByteBuffer.allocate(3);
                while (data.hasRemaining()) {
                    assertTrue(socket.read(data) > 0);
                }
                assertArrayEquals("abc".getBytes(), data.array());
            }
        }
    }

    @Test
    void netaClientUsesJdkListenerAndLocalPath() throws Exception {
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("server"));
        var local = UnixDomainSocketAddress.of(this.directory.resolve("client"));
        this.config.setLocalAddress(local);
        try (var manager = new NetManager(); var listener = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            listener.bind(endpoint);
            var client = manager.connectSync(endpoint, ctx -> {
            }, this.config);
            try (var peer = listener.accept()) {
                assertEquals(local, peer.getRemoteAddress());
                var write = client.sendData(ByteBuf.wrap(new byte[131072]));
                client.shutdownOutput();
                assertEquals(131072, java.nio.channels.Channels.newInputStream(peer).readAllBytes().length);
                write.get(3, TimeUnit.SECONDS);
            }
            client.close().get(3, TimeUnit.SECONDS);
            assertFalse(Files.exists(local.getPath()));
        }
    }

    @ParameterizedTest
    @EnumSource(value = UnixSocketType.class, names = { "DATAGRAM", "SEQPACKET" })
    void rejectOversizeSendWithoutTruncatingOrClosingPeer(UnixSocketType type) throws Exception {
        Assumptions.assumeTrue(type.isSupported());
        this.config.setType(type);
        this.config.setMaxPacketBytes(16);
        var endpoint = UnixDomainSocketAddress.of(this.directory.resolve("packet"));
        BlockingQueue<Integer> counts = new LinkedBlockingQueue<>();
        try (var manager = new NetManager()) {
            manager.bind(endpoint, this.echo, this.config);
            var client = manager.connectSync(endpoint, ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((c, src, dst) -> {
                while (src.hasMore()) {
                    var data = src.takeMessage();
                    counts.add(data.readableBytes());
                    data.release();
                }
                return ProtoStatus.Next;
            }), this.config);
            ByteBuf oversized = ByteBuf.wrap(new byte[17]);
            var tooLarge = client.sendData(oversized);
            var failed = assertThrows(ExecutionException.class, () -> tooLarge.get(3, TimeUnit.SECONDS));
            assertInstanceOf(SoSndException.class, failed.getCause());
            client.sendData(ByteBuf.wrap(new byte[15])).get(3, TimeUnit.SECONDS);
            client.sendData(ByteBuf.wrap(new byte[16])).get(3, TimeUnit.SECONDS);
            assertEquals(15, counts.poll(3, TimeUnit.SECONDS));
            assertEquals(16, counts.poll(3, TimeUnit.SECONDS));
            assertEquals(0, oversized.refCnt());
            assertEquals(31, client.getSndBytes());
        }
    }

    @Test
    void failedBindNeverUnlinksAnExistingFile() throws Exception {
        Path path = Files.writeString(this.directory.resolve("existing"), "preserve");
        var address = UnixDomainSocketAddress.of(path);
        try (NetManager manager = new NetManager()) {
            assertThrows(IOException.class, () -> manager.bind(address, this.echo, this.config));
            assertThrows(IOException.class, () -> manager.connectSync(address, this.echo, this.config));
        }
        assertEquals("preserve", Files.readString(path));
    }
}
