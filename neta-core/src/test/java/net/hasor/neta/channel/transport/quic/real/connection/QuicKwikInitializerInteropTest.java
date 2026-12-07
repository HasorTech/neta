/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.connection;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikEndpoints;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.crypto.Aes128Gcm;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.generic.VariableLengthInteger;
import tech.kwik.core.impl.DecryptionException;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.packet.ShortHeaderPacket;
import static org.junit.jupiter.api.Assertions.*;

@org.junit.jupiter.api.Timeout(20)
class QuicKwikInitializerInteropTest {
    @ParameterizedTest
    @CsvSource({ "V1,configure", "V2,configure", "V1,start", "V2,start", "V1,close", "V2,close" })
    void initializerFailureLeavesListenerAvailable(QuicVersion version, String stage) throws Exception {
        NetManager manager = new NetManager();
        var peerReady = new CompletableFuture<Void>();
        CompletableFuture<QuicChannel> failed = new CompletableFuture<>();
        CompletableFuture<Future<Long>> pendingPing = new CompletableFuture<>();
        CompletableFuture<Boolean> registeredAtStartup = new CompletableFuture<>();
        try {
            QuicSoConfig settings = KwikEndpoints.config(version, true).setStreamMode(QuicChannelMode.STREAM);
            CompletableFuture<QuicChannel> established = new CompletableFuture<>();
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicChannel connection && failed.complete(connection)) {
                    peerReady.orTimeout(5, TimeUnit.SECONDS).join();
                    pendingPing.complete(connection.ping());
                    if (stage.equals("close")) {
                        connection.closeWithError(QuicErrorCode.INTERNAL_ERROR, "initializer closed connection");
                        return;
                    }
                    if (stage.equals("configure")) {
                        throw new IllegalStateException("connection configuration failed");
                    }
                    ctx.addLastDecoder("failing-start", new ProtoHandler<ByteBuf, ByteBuf>() {
                        @Override
                        public void onInit(String name, int poolSize, ProtoContext context) {
                            registeredAtStartup.complete(manager.findChannel(connection.getChannelId()) == connection);
                            throw new IllegalStateException("connection pipeline startup failed");
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<ByteBuf> target) {
                            return ProtoStatus.Next;
                        }
                    });
                }
                if (ctx.getChannel() instanceof QuicStreamChannel stream) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLastDecoder(new LineBasedFrameHandler());
                    ctx.addLast(new StringDuplex());
                    stream.subscribe(event -> stream.sendData(event.getData() + "\n"));
                }
            }, settings);
            KwikEndpoints.onConnection(listener, established::complete);
            var trace = new InitializerTrace(version);
            try (var socket = new InitializerSocket(trace)) {
                var first = KwikEndpoints.client(listener.getListenPort(), version).connectionIdLength(8).socketFactory(dst -> socket).logger(trace).build();
                try {
                    first.connect();
                    var probe = first.createStream(true).getOutputStream();
                    socket.holdProbe = true;
                    probe.write(new byte[360]);
                    probe.close();
                    socket.probe.get(4, TimeUnit.SECONDS);
                    peerReady.complete(null);
                    byte[] lost = socket.lost.get(4, TimeUnit.SECONDS);
                    assertArrayEquals(lost, socket.repeat.get(4, TimeUnit.SECONDS));
                    var close = trace.close.get(4, TimeUnit.SECONDS);
                    assertEquals(0x1c, close.getFrameType());
                    assertEquals(QuicErrorCode.INTERNAL_ERROR, close.getErrorCode());
                    assertEquals(0L, socket.triggeringFrame.get(4, TimeUnit.SECONDS));
                } finally {
                    first.close();
                }
            }
            var abandoned = failed.get(4, TimeUnit.SECONDS);
            assertFalse(established.isDone());
            if (stage.equals("start")) {
                assertTrue(registeredAtStartup.get(1, TimeUnit.SECONDS));
            }
            assertTrue(abandoned.isClose());
            assertNull(manager.findChannel(abandoned.getChannelId()));
            Future<Long> ping = pendingPing.get(3, TimeUnit.SECONDS);
            assertTrue(ping.isDone());
            assertThrows(ExecutionException.class, () -> ping.get(1, TimeUnit.SECONDS));
            var next = KwikEndpoints.client(listener.getListenPort(), version).build();
            try {
                next.connect();
                var stream = next.createStream(true);
                byte[] request = "next connection\n".getBytes(StandardCharsets.UTF_8);
                stream.getOutputStream().write(request);
                stream.getOutputStream().flush();
                assertArrayEquals(request, stream.getInputStream().readNBytes(request.length));
                assertNotSame(abandoned, established.get(2, TimeUnit.SECONDS));
            } finally {
                next.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static final class InitializerTrace extends NullLogger {
        final    Version                                 version;
        final    CompletableFuture<ConnectionCloseFrame> close = new CompletableFuture<>();
        volatile ClosePacketKeys                         keys;
        volatile long                                    largest;

        InitializerTrace(QuicVersion version) {
            this.version = Version.of(version);
        }

        @Override
        public void secret(String label, byte[] value) {
            if (label.equals("ServerApplicationTrafficSecret: ")) {
                keys = new ClosePacketKeys(version, value);
            }
        }

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof ShortHeaderPacket) {
                largest = Math.max(largest, packet.getPacketNumber());
                for (var frame : packet.getFrames()) {
                    if (frame instanceof ConnectionCloseFrame closing)
                        close.complete(closing);
                }
            }
        }
    }

    private static final class ClosePacketKeys extends Aes128Gcm {
        private byte[] plaintext;

        ClosePacketKeys(Version version, byte[] trafficSecret) {
            super(version, Role.Server, false, trafficSecret, null, new NullLogger());
        }

        @Override
        public byte[] aeadDecrypt(byte[] associatedData, byte[] ciphertext, byte[] nonce) throws DecryptionException {
            plaintext = super.aeadDecrypt(associatedData, ciphertext, nonce);
            return plaintext;
        }

        long triggeringFrameType() throws Exception {
            var payload = ByteBuffer.wrap(plaintext);
            long type;
            do {
                type = VariableLengthInteger.parseLong(payload);
            } while (type == 0);
            assertEquals(0x1c, type);
            assertEquals(QuicErrorCode.INTERNAL_ERROR, VariableLengthInteger.parseLong(payload));
            return VariableLengthInteger.parseLong(payload);
        }
    }

    private static final class InitializerSocket extends DatagramSocket {
        volatile boolean                           holdProbe;
        final    CompletableFuture<DatagramPacket> probe           = new CompletableFuture<>();
        final    InitializerTrace                  trace;
        final    CompletableFuture<Long>           triggeringFrame = new CompletableFuture<>();
        final    CompletableFuture<byte[]>         lost            = new CompletableFuture<>();
        final    CompletableFuture<byte[]>         repeat          = new CompletableFuture<>();

        InitializerSocket(InitializerTrace trace) throws SocketException {
            super(new InetSocketAddress("127.0.0.1", 0));
            this.trace = trace;
        }

        @Override
        public void send(DatagramPacket packet) throws IOException {
            if (holdProbe && packet.getLength() >= 360 && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                byte[] bytes = Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
                probe.complete(new DatagramPacket(bytes, bytes.length, packet.getSocketAddress()));
                return;
            }
            super.send(packet);
        }

        @Override
        public void receive(DatagramPacket datagram) throws IOException {
            int capacity = datagram.getLength();
            while (true) {
                datagram.setLength(capacity);
                super.receive(datagram);
                int offset = datagram.getOffset();
                if ((datagram.getData()[offset] & 0x80) != 0 || trace.keys == null)
                    return;
                byte[] bytes = Arrays.copyOfRange(datagram.getData(), offset, offset + datagram.getLength());
                if (lost.isDone()) {
                    if (Arrays.equals(lost.getNow(null), bytes))
                        repeat.complete(bytes);
                    return;
                }
                var packet = new ShortHeaderPacket(trace.version);
                try {
                    var keys = trace.keys;
                    packet.parse(ByteBuffer.wrap(bytes.clone()), keys, trace.largest, new NullLogger(), 8);
                    if (packet.getFrames().stream().anyMatch(ConnectionCloseFrame.class::isInstance)) {
                        triggeringFrame.complete(keys.triggeringFrameType());
                    }
                } catch (Exception failure) {
                    lost.completeExceptionally(failure);
                    repeat.completeExceptionally(failure);
                    return;
                }
                if (packet.getFrames().stream().noneMatch(ConnectionCloseFrame.class::isInstance))
                    return;
                lost.complete(bytes);
                // Release the protected probe on the same receive callback that discards the close.
                super.send(probe.join());
            }
        }
    }
}
