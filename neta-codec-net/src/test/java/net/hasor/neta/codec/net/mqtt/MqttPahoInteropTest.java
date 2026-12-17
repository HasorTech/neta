/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Connects real Eclipse Paho clients (MQTT 3.1, 3.1.1 and 5.0) over TCP or WebSocket to an in-memory
 * broker built on this codec. The broker sits behind {@link MqttDuplex} in the
 * pipeline, answers CONNECT, SUBSCRIBE, PUBLISH, PUBACK and PINGREQ and echoes every
 * published payload back to the client.
 * @author 赵永春 (zyc@hasor.net)
 */
public class MqttPahoInteropTest {
    @ParameterizedTest
    @ValueSource(strings = { "tcp", "ws" })
    public void pahoV3ClientRoundTrip(String transport) throws Throwable {
        runPahoRoundTrip(transport, false, org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_3_1_1);
    }

    @ParameterizedTest
    @ValueSource(strings = { "tcp", "ws" })
    public void pahoV31ClientRoundTrip(String transport) throws Throwable {
        // MQTT 3.1: the CONNECT wire format uses the MQIsdp protocol name and level 3.
        runPahoRoundTrip(transport, false, org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_3_1);
    }

    @ParameterizedTest
    @ValueSource(strings = { "tcp", "ws" })
    public void pahoV5ClientRoundTrip(String transport) throws Throwable {
        runPahoRoundTrip(transport, true, org.eclipse.paho.client.mqttv3.MqttConnectOptions.MQTT_VERSION_3_1_1);
    }

    private void runPahoRoundTrip(String transport, boolean mqtt5, int pahoVersion) throws Throwable {
        try (NetManager neta = new NetManager()) {
            ProtoInitializer tcp = ctx -> {
                ctx.addLast(new MqttDuplex());
                ctx.addLast(new MiniBroker());
            };
            boolean ws = StringUtils.equals("ws", transport);
            var listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), ws ? MqttWebSocketTest.broker() : tcp, TcpProvider.newConfig());
            String uri = transport + "://127.0.0.1:" + listen.getListenPort() + (ws ? "/mqtt" : "");

            CountDownLatch messageArrived = new CountDownLatch(1);
            AtomicReference<byte[]> arrived = new AtomicReference<>();
            if (!mqtt5) {
                org.eclipse.paho.client.mqttv3.MqttClient client = new org.eclipse.paho.client.mqttv3.MqttClient(uri, "neta-v3", new org.eclipse.paho.client.mqttv3.persist.MemoryPersistence());
                org.eclipse.paho.client.mqttv3.MqttConnectOptions options = new org.eclipse.paho.client.mqttv3.MqttConnectOptions();
                options.setMqttVersion(pahoVersion);
                options.setConnectionTimeout(5);
                client.connect(options);
                client.subscribe("interop/test", 1, (topic, msg) -> {
                    arrived.set(msg.getPayload());
                    messageArrived.countDown();
                });

                org.eclipse.paho.client.mqttv3.MqttMessage message = new org.eclipse.paho.client.mqttv3.MqttMessage("hello v3".getBytes());
                message.setQos(1);
                client.publish("interop/test", message);

                assertTrue(messageArrived.await(5, TimeUnit.SECONDS), "v3 echo received");
                assertArrayEquals("hello v3".getBytes(), arrived.get());
                client.disconnect();
                client.close();
            } else {
                org.eclipse.paho.mqttv5.client.MqttClient client = new org.eclipse.paho.mqttv5.client.MqttClient(uri, "neta-v5", new org.eclipse.paho.mqttv5.client.persist.MemoryPersistence());
                org.eclipse.paho.mqttv5.client.MqttConnectionOptions options = new org.eclipse.paho.mqttv5.client.MqttConnectionOptions();
                options.setCleanStart(true);
                options.setConnectionTimeout(5);
                client.setCallback(new org.eclipse.paho.mqttv5.client.MqttCallback() {
                    @Override
                    public void disconnected(org.eclipse.paho.mqttv5.client.MqttDisconnectResponse disconnectResponse) {
                    }

                    @Override
                    public void mqttErrorOccurred(org.eclipse.paho.mqttv5.common.MqttException exception) {
                    }

                    @Override
                    public void messageArrived(String topic, org.eclipse.paho.mqttv5.common.MqttMessage message) {
                        arrived.set(message.getPayload());
                        messageArrived.countDown();
                    }

                    @Override
                    public void deliveryComplete(org.eclipse.paho.mqttv5.client.IMqttToken token) {
                    }

                    @Override
                    public void connectComplete(boolean reconnect, String serverURI) {
                    }

                    @Override
                    public void authPacketArrived(int reasonCode, org.eclipse.paho.mqttv5.common.packet.MqttProperties properties) {
                    }
                });
                client.connect(options);
                // The 3-argument subscribe overloads of the Paho v5 1.2.5 client recurse
                // infinitely, so the callback is used instead of a per-subscription listener.
                client.subscribe("interop/test", 1);

                org.eclipse.paho.mqttv5.common.MqttMessage message = new org.eclipse.paho.mqttv5.common.MqttMessage("hello v5".getBytes());
                message.setQos(1);
                client.publish("interop/test", message);

                assertTrue(messageArrived.await(5, TimeUnit.SECONDS), "v5 echo received");
                assertArrayEquals("hello v5".getBytes(), arrived.get());
                client.disconnect();
                client.close();
            }
        }
    }
}
