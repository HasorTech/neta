/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.udp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.channel.transport.udp.UdpTransport;
import net.hasor.neta.channel.transport.udt.UdtProvider;
import net.hasor.neta.codec.ssl.SoSslUtils;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslProtocol;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class UdpPacketInfoTest {
    private static final String SECOND = System.getProperty("neta.test.udp.secondAddress", "127.0.0.2");

    public static boolean nativeAvailable() {
        String path = NativeLibraryResolver.platform("neta.udp.native") + "/" + System.mapLibraryName("neta_udp");
        return System.getProperty("neta.udp.native.library") != null || NativeUdpPacketInfo.class.getResource(path) != null;
    }

    @Test
    void defaultAndSpecificBindsWorkWithoutNativeSupport() throws Exception {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(4096);
        assertFalse(config.isPacketInfoEnabled());
        try (var server = new NetManager()) {
            var wildcard = server.bind(new InetSocketAddress("0.0.0.0", 0), ctx -> {
            }, config);
            assertTrue(wildcard.getListenPort() > 0);
            config.setPacketInfoEnabled(true);
            var specific = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            assertTrue(specific.getListenPort() > 0);
        }
    }

    @Test
    @DisabledIf("nativeAvailable")
    void explicitRequestDoesNotSilentlyLoseTheDestination() throws Exception {
        try (var server = new NetManager()) {
            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(4096);
            config.setPacketInfoEnabled(true);
            var failure = assertThrows(java.io.IOException.class, () -> server.bind(new InetSocketAddress("0.0.0.0", 0), ctx -> {
            }, config));
            assertTrue(failure.getMessage().contains("explicit local IP address"));
        }
    }

    @Test
    @EnabledIf("nativeAvailable")
    void oneClientUsesTwoLocalAddressesAndReusesEachLogicalChannel() throws Exception {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(4096);
        config.setPacketInfoEnabled(true);
        var accepted = new LinkedBlockingQueue<NetChannel>();
        try (var server = new NetManager(); var client = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            client.setSoTimeout(5000);
            server.subscribe(PlayLoad::isInbound, payload -> {
                NetChannel channel = (NetChannel) payload.getSource();
                accepted.add(channel);
                channel.sendData(payload.getData());
            });
            var listener = server.bind(new InetSocketAddress("0.0.0.0", 0), ctx -> ctx.addLast("text", new StringDuplex()), config);
            NetChannel[] channels = new NetChannel[2];
            for (int i = 0; i < 8; i++) {
                int index = i % 2;
                var target = new InetSocketAddress(index == 0 ? "127.0.0.1" : SECOND, listener.getListenPort());
                byte[] request = ("ping-" + i).getBytes(StandardCharsets.US_ASCII);
                client.send(new DatagramPacket(request, request.length, target));
                var reply = new DatagramPacket(new byte[request.length], request.length);
                client.receive(reply);
                assertEquals(target, reply.getSocketAddress());
                assertArrayEquals(request, reply.getData());
                NetChannel channel = accepted.poll(5, TimeUnit.SECONDS);
                assertNotNull(channel);
                assertEquals(target, channel.getLocalAddr());
                if (i < 2) {
                    channels[index] = channel;
                } else {
                    assertSame(channels[index], channel);
                }
            }
            assertNotSame(channels[0], channels[1]);
        }
    }

    @Test
    @EnabledIf("nativeAvailable")
    void sendsOnlyTheSelectedBufferRange() throws Exception {
        try (var transport = UdpTransport.open(null, 4096, this); var client = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            transport.bind(new InetSocketAddress("0.0.0.0", 0));
            transport.enablePacketInfo();
            transport.enablePacketInfo();
            var local = new InetSocketAddress("127.0.0.1", ((InetSocketAddress) transport.getLocalAddress()).getPort());
            client.setSoTimeout(5000);
            for (ByteBuffer buffer : new ByteBuffer[] { ByteBuffer.allocateDirect(2048), ByteBuffer.allocate(2048) }) {
                for (int length : new int[] { 3, 1200 }) {
                    byte[] request = new byte[length];
                    java.util.Arrays.fill(request, (byte) 42);
                    ByteBuffer slice = buffer.clear().position(5).slice();
                    slice.position(3).put(request).flip().position(3);
                    for (var data : new ByteBuffer[] { slice.asReadOnlyBuffer(), slice }) {
                        assertEquals(length, transport.send(data, local, client.getLocalSocketAddress()));
                        assertFalse(data.hasRemaining());
                        var reply = new DatagramPacket(new byte[2048], 2048);
                        client.receive(reply);
                        assertEquals(local, reply.getSocketAddress());
                        assertEquals(length, reply.getLength());
                        assertArrayEquals(request, java.util.Arrays.copyOf(reply.getData(), length));
                    }
                }
            }
            transport.close();
            assertThrows(ClosedChannelException.class, () -> transport.send(ByteBuffer.allocate(1), local, client.getLocalSocketAddress()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @EnabledIf("nativeAvailable")
    void wildcardListenerRepliesFromTheSelectedIpForDtlsAndUdt(boolean dtls) throws Exception {
        var config = dtls ? UdpProvider.newConfig() : UdtProvider.newConfig();
        config.setRcvPacketSize(4096);
        config.setPacketInfoEnabled(true);
        ProtoInitializer pipeline = ctx -> {
            if (dtls) {
                ctx.addLast("ssl", new SslDuplex(SoSslUtils.sslConfig(SslProtocol.DTLS_v1_2)));
            }
            ctx.addLast("text", new StringDuplex());
        };
        try (var server = new NetManager(); var client = new NetManager()) {
            var addresses = new LinkedBlockingQueue<Object>();
            var replies = new LinkedBlockingQueue<Object>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                NetChannel channel = (NetChannel) payload.getSource();
                addresses.add(channel.getLocalAddr());
                channel.sendData(payload.getData());
            });
            client.subscribe(PlayLoad::isInbound, payload -> replies.add(payload.getData()));
            var listen = server.bind(new InetSocketAddress("0.0.0.0", 0), pipeline, config);
            var target = new InetSocketAddress(SECOND, listen.getListenPort());
            var channel = client.connectSync(target, pipeline, config);
            channel.sendData("echo").get(5, TimeUnit.SECONDS);
            assertEquals(target, addresses.poll(5, TimeUnit.SECONDS));
            assertEquals("echo", replies.poll(5, TimeUnit.SECONDS));
        }
    }
}
