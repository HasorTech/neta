/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.udp;
import java.io.InputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.packet.QuicVersionNegotiation;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "neta.test.udp.native", matches = "true")
class QuicWildcardAddressTest {
    @ParameterizedTest
    @CsvSource({ "0.0.0.0,127.0.0.1,V1", "0.0.0.0,127.0.0.1,V2", "::,::1,V1", "::,::1,V2" })
    void repliesFromEachAddressReachedThroughTheSameListener(String wildcard, String first, String version) throws Exception {
        String second = System.getProperty("neta.test.udp.secondAddress", "127.0.0.2");
        var quicVersion = "V1".equals(version) ? QuicVersion.V1 : QuicVersion.V2;
        var acceptedAddresses = new ArrayBlockingQueue<InetSocketAddress>(2);
        ProtoInitializer pipeline = ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLastDecoder("line", new LineBasedFrameHandler(256));
                ctx.addLast("text", new StringDuplex());
            }
        };
        var serverConfig = QuicProvider.newConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
        serverConfig.setSslConfig(serverSsl());
        var clientConfig = QuicProvider.newConfig().setQuicVersion(quicVersion);
        clientConfig.setSslConfig(clientSsl());

        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            server.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text && payload.getSource() instanceof NetChannel stream) {
                    acceptedAddresses.add((InetSocketAddress) stream.getLocalAddr());
                    stream.sendData(text + "\n");
                }
            });
            var listener = server.bind(new InetSocketAddress(wildcard, 0), pipeline, serverConfig);
            for (String target : new String[] { first, second }) {
                var destination = new InetSocketAddress(target, listener.getListenPort());
                var replies = new ArrayBlockingQueue<String>(1);
                var channel = (QuicChannel) client.connectSync(destination, pipeline, clientConfig);
                var stream = channel.newBidiStreamSync();
                stream.subscribe(PlayLoad::isInbound, payload -> {
                    if (payload.getData() instanceof String text) {
                        replies.add(text);
                    }
                });
                stream.sendData(target + "\n").get(5, TimeUnit.SECONDS);
                assertEquals(target, replies.poll(5, TimeUnit.SECONDS));
                assertEquals(destination, acceptedAddresses.poll(5, TimeUnit.SECONDS));

                // Validate a new client path while the server keeps the original local IP.
                channel.ping(5000).get(5, TimeUnit.SECONDS);
                channel.migrate().get(5, TimeUnit.SECONDS);
                stream.sendData("after migration\n").get(5, TimeUnit.SECONDS);
                assertEquals("after migration", replies.poll(5, TimeUnit.SECONDS));
                assertEquals(destination, acceptedAddresses.poll(5, TimeUnit.SECONDS));

                channel.close().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void statelessRepliesUseTheAddressHitByTheDatagram() throws Exception {
        String second = System.getProperty("neta.test.udp.secondAddress", "127.0.0.2");
        var config = QuicProvider.newConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
        config.setSslConfig(serverSsl());
        try (NetManager server = new NetManager(); DatagramSocket client = new DatagramSocket()) {
            var listener = server.bind(new InetSocketAddress("0.0.0.0", 0), ctx -> {
            }, config);
            client.setSoTimeout(5000);
            var destination = new InetSocketAddress(second, listener.getListenPort());

            byte[] unsupported = new byte[1200];
            ByteBuffer.wrap(unsupported).put((byte) 0xc0).putInt(0xfaceb00c).put((byte) 8).putLong(1).put((byte) 8).putLong(2);
            assertTrue(QuicVersionNegotiation.matchesHeader(exchange(client, destination, unsupported)));

            byte[] initial = new byte[1200];
            ByteBuffer request = ByteBuffer.wrap(initial);
            request.put((byte) 0xc0).putInt(QuicVersion.VERSION_1).put((byte) 8).putLong(3).put((byte) 8).putLong(4);
            request.put((byte) 1).put((byte) 1); // One byte from an unrecognized token format.
            request.putShort((short) (0x4000 | (request.remaining() - 2)));
            assertTrue(QuicRetryPacket.matchesHeader(exchange(client, destination, initial)));
        }
    }

    private static byte[] exchange(DatagramSocket socket, InetSocketAddress destination, byte[] data) throws Exception {
        socket.send(new DatagramPacket(data, data.length, destination));
        var response = new DatagramPacket(new byte[1200], 1200);
        socket.receive(response);
        assertEquals(destination, response.getSocketAddress());
        return Arrays.copyOf(response.getData(), response.getLength());
    }

    private static SslConfig serverSsl() {
        var ssl = new SslConfig();
        ssl.setAuthType(SslAuthKeyType.PEM);
        ssl.setPemCertChain("ssl/ca/server.crt");
        ssl.setPemPrivate("ssl/ca/server.pem");
        ssl.setAppProtocol(new String[] { "udp-native-test" });
        return ssl;
    }

    private static SslConfig clientSsl() throws Exception {
        var ssl = new SslConfig();
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream ca = QuicWildcardAddressTest.class.getResourceAsStream("/ssl/ca/ca.crt")) {
            trust.setCertificateEntry("test-ca", SslUtils.toX509Certificates(ca)[0]);
        }
        ssl.setKeyStore(trust);
        ssl.setEndpointAlgorithm("HTTPS");
        ssl.setPeerHost("localhost");
        ssl.setAppProtocol(new String[] { "udp-native-test" });
        return ssl;
    }
}
