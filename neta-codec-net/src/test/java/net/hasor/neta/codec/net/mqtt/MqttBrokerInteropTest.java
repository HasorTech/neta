/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** External broker, enabled only by :neta-codec-net:mqttBrokerTest. */
@Tag("test-fixture")
class MqttBrokerInteropTest {
    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void exchangeWithExternalBroker(MqttVersion version) throws Exception {
        String broker = System.getProperty("mqtt.test.broker");
        int split = broker.lastIndexOf(':');
        var address = new InetSocketAddress(broker.substring(0, split), Integer.parseInt(broker.substring(split + 1)));

        try (NetManager neta = new NetManager()) {
            NetChannel channel = switch (System.getProperty("mqtt.test.transport")) {
                case "tcp" -> neta.connectSync(address, ctx -> ctx.addLast(new MqttDuplex()), TcpProvider.newConfig());
                case "ws" -> MqttWebSocketTest.connect(neta, address, false);
                case "wss" -> MqttWebSocketTest.connect(neta, address, true);
                case "quic" -> MqttQuicTest.connect(neta, address);
                default -> throw new IllegalArgumentException("mqtt.test.transport must be tcp, ws, wss or quic");
            };
            MqttExchange.exchange(channel, version);
        }
    }
}
