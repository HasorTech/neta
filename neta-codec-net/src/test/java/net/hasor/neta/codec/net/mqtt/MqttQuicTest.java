/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MqttQuicTest {
    @Test
    void mqtt5ExchangeUsesOneAuthenticatedBidirectionalStream() throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            SslConfig tls = new SslConfig();
            tls.setAuthType(SslAuthKeyType.PEM);
            tls.setPemCertChain("ssl/server.crt");
            tls.setPemPrivate("ssl/server.pem");
            tls.setAppProtocol(new String[] { "mqtt" });
            var config = QuicProvider.newConfig();
            config.setSslConfig(tls);
            config.setTicketPolicy(QuicTicketPolicy.REJECT);

            var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel) {
                    ctx.addLast(new QuicMessageByteBufDuplex());
                    ctx.addLast(new MqttDuplex());
                    ctx.addLast(new MiniBroker());
                }
            }, config);

            var address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            QuicStreamChannel stream = connect(client, address);
            MqttExchange.exchange(stream, MqttVersion.MQTT_5);
            assertEquals(0, stream.getStreamId());
            assertTrue(stream.isBidi());
        }
    }

    static QuicStreamChannel connect(NetManager client, InetSocketAddress address) throws Exception {
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var input = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trust.setCertificateEntry("mqtt-ca", SslUtils.toX509Certificates(input)[0]);
        }

        SslConfig tls = new SslConfig();
        tls.setKeyStore(trust);
        tls.setPeerHost("localhost");
        tls.setSniHostName("localhost");
        tls.setAppProtocol(new String[] { "mqtt" });
        var config = QuicProvider.newConfig();
        config.setSslConfig(tls);

        QuicChannel connection = (QuicChannel) client.connectSync(address, ctx -> {
            if (ctx.getChannel() instanceof QuicStreamChannel) {
                ctx.addLast(new QuicMessageByteBufDuplex());
                ctx.addLast(new MqttDuplex());
            }
        }, config);
        QuicStreamChannel stream = connection.newBidiStreamSync();
        assertEquals("TLSv1.3", connection.getSslContext().getProtocol());
        assertEquals("mqtt", connection.getSslContext().getApplicationProtocol());
        return stream;
    }
}
