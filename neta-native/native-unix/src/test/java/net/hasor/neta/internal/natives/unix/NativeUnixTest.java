/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.internal.natives.unix;
import java.io.IOException;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Timeout(15)
class NativeUnixTest {
    private final NativeUnix unix = new NativeUnix();
    @TempDir
    Path directory;

    @Test
    void nativeListenerCanReplyToJdkClientAfterEof() throws Exception {
        var address = this.address("listener");
        try (var listener = this.unix.open(NativeUnix.STREAM)) {
            listener.bind(address);
            listener.listen(8);
            assertNull(listener.accept(null));

            try (var client = SocketChannel.open(address); var accepted = this.accept(listener)) {
                assertTrue(accepted.descriptor().valid());
                byte[] bytes = new byte[16];
                assertEquals(NativeUnix.AGAIN, accepted.read(bytes, bytes.length, null));
                client.write(ByteBuffer.wrap(new byte[] { 7 }));
                client.shutdownOutput();
                assertEquals(1, this.read(accepted, bytes, null));
                assertEquals(7, bytes[0]);
                assertEquals(0, this.read(accepted, bytes, null));

                assertEquals(1, accepted.write(new byte[] { 5, 6 }, 1, 1, null));
                accepted.shutdownOutput();
                var reply = ByteBuffer.allocate(8);
                assertEquals(1, client.read(reply));
                assertEquals(6, reply.get(0));
                assertEquals(-1, client.read(reply));
            }
        }
    }

    @Test
    void unregisteredChannelReleasesSocketImmediately() throws Exception {
        var address = this.address("unregistered");
        try (var listener = this.unix.open(NativeUnix.STREAM)) {
            listener.bind(address);
            listener.listen(1);
            try (var peer = SocketChannel.open(address); var socket = this.accept(listener)) {
                var channel = socket.selectableChannel();
                assertFalse(channel.isBlocking());
                assertSame(channel, socket.selectableChannel());
                channel.close();
                assertEquals(-1, peer.read(ByteBuffer.allocate(1)));
                assertThrows(ClosedChannelException.class, socket::descriptor);
                assertThrows(ClosedChannelException.class, socket::selectableChannel);
                socket.close();
            }
        }
    }

    @Test
    void socketCloseWaitsForTheLastSelectorBeforeReleasingTheDescriptor() throws Exception {
        var address = this.address("registered");
        try (var listener = this.unix.open(NativeUnix.STREAM)) {
            listener.bind(address);
            listener.listen(1);
            try (var peer = SocketChannel.open(address); var socket = this.accept(listener); //
                 var first = Selector.open(); var last = Selector.open()) {
                var channel = socket.selectableChannel();
                channel.register(first, SelectionKey.OP_READ);
                channel.register(last, SelectionKey.OP_READ);
                peer.write(ByteBuffer.wrap(new byte[] { 5 }));
                assertEquals(1, first.select(3000));
                assertEquals(1, last.select(3000));
                assertEquals(1, socket.read(new byte[1], 1, null));

                socket.close();
                channel.close();
                assertFalse(channel.isOpen());
                assertThrows(ClosedChannelException.class, () -> socket.read(new byte[1], 1, null));
                first.selectNow();
                assertTrue(channel.isRegistered());
                peer.configureBlocking(false);
                assertEquals(0, peer.read(ByteBuffer.allocate(1)));
                last.selectNow();
                assertFalse(channel.isRegistered());
                peer.configureBlocking(true);
                assertEquals(-1, peer.read(ByteBuffer.allocate(1)));
            }
        }
    }

    @Test
    void nativeClientConnectsToJdkListener() throws Exception {
        var address = this.address("jdk");
        try (var listener = ServerSocketChannel.open(StandardProtocolFamily.UNIX); var client = this.unix.open(NativeUnix.STREAM)) {
            listener.bind(address);
            this.connect(client, address);
            try (var peer = listener.accept()) {
                peer.write(ByteBuffer.wrap(new byte[] { 8 }));
                byte[] data = new byte[16];
                assertEquals(1, this.read(client, data, null));
                assertEquals(8, data[0]);
                client.shutdownInput();
            }
        }
    }

    @Test
    void sequencePacketsPreserveBoundariesAndClientAddress() throws Exception {
        assumeTrue(this.unix.isSupported(NativeUnix.SEQPACKET));
        var server = this.address("seq");
        var local = this.address("client");
        try (var listener = this.unix.open(NativeUnix.SEQPACKET); var client = this.unix.open(NativeUnix.SEQPACKET)) {
            listener.bind(server);
            listener.listen(1);
            client.bind(local);
            this.connect(client, server);
            byte[] name = new byte[NativeUnix.ADDRESS_BYTES];
            try (var peer = listener.accept(name)) {
                assertNotNull(peer);
                assertEquals(local, this.unix.decode(name));
                byte[] data = { 1, 2, 3 };
                assertEquals(1, client.write(data, 0, 1, null));
                assertEquals(2, client.write(data, 1, 2, null));
                assertEquals(1, this.read(peer, data, null));
                assertEquals(1, data[0]);
                assertEquals(2, this.read(peer, data, null));
                assertEquals(2, data[0]);
                assertEquals(3, data[1]);
            }
        }
    }

    @Test
    void datagramsCanReplyToDifferentPeersUsingTheSameAddressBuffer() throws Exception {
        assumeTrue(this.unix.isSupported(NativeUnix.DATAGRAM));
        var address = this.address("server");
        byte[] destination = this.unix.encode(address);
        byte[] sender = new byte[NativeUnix.ADDRESS_BYTES];
        try (var server = this.unix.open(NativeUnix.DATAGRAM)) {
            server.bind(address);
            for (String path : new String[] { "long-name", "short" }) {
                var local = this.address(path);
                try (var client = this.unix.open(NativeUnix.DATAGRAM)) {
                    client.bind(local);
                    byte[] data = path.getBytes(StandardCharsets.UTF_8);
                    assertEquals(data.length, client.write(data, 0, data.length, destination));
                    byte[] packet = new byte[32];
                    int count = this.read(server, packet, sender);
                    assertEquals(local, this.unix.decode(sender));
                    assertEquals(count, server.write(packet, 0, count, this.unix.encode(this.unix.decode(sender))));
                    int length = this.read(client, packet, null);
                    assertEquals(path, new String(packet, 0, length, StandardCharsets.UTF_8));
                }
            }
        }
    }

    @Test
    void bindWillNotReplaceAnExistingListener() throws Exception {
        var address = this.address("busy");
        try (var owner = this.unix.open(NativeUnix.STREAM); var other = this.unix.open(NativeUnix.STREAM)) {
            owner.bind(address);
            owner.listen(1);
            assertThrows(IOException.class, () -> other.bind(address));
            try (var client = SocketChannel.open(address); var accepted = this.accept(owner)) {
                assertTrue(client.isConnected());
                assertNotNull(accepted);
            }
        }
    }

    @Test
    void missingDestinationFailsConnect() throws Exception {
        try (var socket = this.unix.open(NativeUnix.STREAM)) {
            assertThrows(IOException.class, () -> this.connect(socket, this.address("absent")));
        }
    }

    @Test
    void invalidBufferRangesAreRejectedBeforeNativeIo() throws Exception {
        try (var socket = this.unix.open(NativeUnix.STREAM)) {
            byte[] data = new byte[8];
            assertThrows(IndexOutOfBoundsException.class, () -> socket.write(data, 3, 6, null));
            assertThrows(IndexOutOfBoundsException.class, () -> socket.read(data, 9, null));
        }
    }

    @Test
    void closedSocketCannotOperateOnAReusedDescriptor() throws Exception {
        var closed = this.unix.open(NativeUnix.STREAM);
        closed.close();
        try (var next = this.unix.open(NativeUnix.STREAM)) {
            closed.close();
            assertThrows(ClosedChannelException.class, closed::descriptor);
            assertThrows(ClosedChannelException.class, () -> closed.read(new byte[1], 1, null));
            next.bind(this.address("next"));
            next.listen(1);
        }
    }

    private UnixDomainSocketAddress address(String name) {
        return UnixDomainSocketAddress.of(this.directory.resolve(name));
    }

    private void connect(NativeUnix.Socket socket, UnixDomainSocketAddress address) throws Exception {
        byte[] target = this.unix.encode(address);
        int result = socket.connect(target);
        while (result != 0) {
            Thread.sleep(1);
            result = socket.connect(result == NativeUnix.AGAIN ? target : null);
        }
    }

    private NativeUnix.Socket accept(NativeUnix.Socket listener) throws Exception {
        NativeUnix.Socket peer;
        while ((peer = listener.accept(null)) == null) {
            Thread.sleep(1);
        }
        return peer;
    }

    private int read(NativeUnix.Socket socket, byte[] buffer, byte[] address) throws Exception {
        int count;
        while ((count = socket.read(buffer, buffer.length, address)) == NativeUnix.AGAIN) {
            Thread.sleep(1);
        }
        return count;
    }
}
