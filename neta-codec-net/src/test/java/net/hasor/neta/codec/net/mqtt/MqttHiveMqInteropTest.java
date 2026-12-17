/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

/**
 * Connects the HiveMQ MQTT client library (an independent third implementation) over
 * TCP to the in-memory {@link MiniBroker}, once with MQTT 3.1.1 and once with MQTT 5.0.
 * @author 赵永春 (zyc@hasor.net)
 */
public class MqttHiveMqInteropTest {
    @Test
    public void hivemqV3ClientRoundTrip() throws Throwable {
        NetManager neta = new NetManager();
        try {
            NetListen listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLast(new MqttDuplex());
                ctx.addLast(new MiniBroker());
            }, TcpProvider.newConfig());
            int port = listen.getListenPort();

            com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient client = com.hivemq.client.mqtt.MqttClient.builder()//
                    .useMqttVersion3().identifier("neta-hivemq3")//
                    .serverHost("127.0.0.1").serverPort(port)//
                    .buildBlocking();
            client.connectWith().keepAlive(60).send();

            com.hivemq.client.mqtt.mqtt3.Mqtt3BlockingClient.Mqtt3Publishes publishes = client.publishes(com.hivemq.client.mqtt.MqttGlobalPublishFilter.ALL);
            client.subscribeWith().topicFilter("interop/test")//
                    .qos(com.hivemq.client.mqtt.datatypes.MqttQos.AT_LEAST_ONCE).send();

            client.publishWith().topic("interop/test")//
                    .payload("hello hivemq3".getBytes()).qos(com.hivemq.client.mqtt.datatypes.MqttQos.AT_LEAST_ONCE).send();

            com.hivemq.client.mqtt.mqtt3.message.publish.Mqtt3Publish echo = publishes.receive(10, TimeUnit.SECONDS).orElseThrow(() -> new AssertionError("echo not received"));
            assertArrayEquals("hello hivemq3".getBytes(), echo.getPayloadAsBytes(), "hivemq v3 echo received");
            client.disconnect();
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void hivemqV5ClientRoundTrip() throws Throwable {
        NetManager neta = new NetManager();
        try {
            NetListen listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLast(new MqttDuplex());
                ctx.addLast(new MiniBroker());
            }, TcpProvider.newConfig());
            int port = listen.getListenPort();

            com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient client = com.hivemq.client.mqtt.MqttClient.builder()//
                    .useMqttVersion5().identifier("neta-hivemq5")//
                    .serverHost("127.0.0.1").serverPort(port)//
                    .buildBlocking();
            client.connectWith().cleanStart(true).keepAlive(60).send();

            com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient.Mqtt5Publishes publishes = client.publishes(com.hivemq.client.mqtt.MqttGlobalPublishFilter.ALL);
            client.subscribeWith().topicFilter("interop/test")//
                    .qos(com.hivemq.client.mqtt.datatypes.MqttQos.AT_LEAST_ONCE).send();

            client.publishWith().topic("interop/test")//
                    .payload("hello hivemq5".getBytes()).qos(com.hivemq.client.mqtt.datatypes.MqttQos.AT_LEAST_ONCE).send();

            com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish echo = publishes.receive(10, TimeUnit.SECONDS).orElseThrow(() -> new AssertionError("echo not received"));
            assertArrayEquals("hello hivemq5".getBytes(), echo.getPayloadAsBytes(), "hivemq v5 echo received");
            client.disconnect();
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void hivemqV5ClientQos2RoundTrip() throws Throwable {
        NetManager neta = new NetManager();
        try {
            NetListen listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLast(new MqttDuplex());
                ctx.addLast(new MiniBroker());
            }, TcpProvider.newConfig());
            int port = listen.getListenPort();

            com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient client = com.hivemq.client.mqtt.MqttClient.builder()//
                    .useMqttVersion5().identifier("neta-hivemq5q2")//
                    .serverHost("127.0.0.1").serverPort(port)//
                    .buildBlocking();
            client.connectWith().cleanStart(true).keepAlive(60).send();

            com.hivemq.client.mqtt.mqtt5.Mqtt5BlockingClient.Mqtt5Publishes publishes = client.publishes(com.hivemq.client.mqtt.MqttGlobalPublishFilter.ALL);
            client.subscribeWith().topicFilter("interop/test")//
                    .qos(com.hivemq.client.mqtt.datatypes.MqttQos.AT_LEAST_ONCE).send();

            // QoS 2 exercises the PUBREC / PUBREL / PUBCOMP exchange against the codec.
            client.publishWith().topic("interop/test")//
                    .payload("hello qos2".getBytes()).qos(com.hivemq.client.mqtt.datatypes.MqttQos.EXACTLY_ONCE).send();

            com.hivemq.client.mqtt.mqtt5.message.publish.Mqtt5Publish echo = publishes.receive(10, TimeUnit.SECONDS).orElseThrow(() -> new AssertionError("echo not received"));
            assertArrayEquals("hello qos2".getBytes(), echo.getPayloadAsBytes(), "hivemq qos2 echo received");
            client.disconnect();
        } finally {
            neta.shutdown();
        }
    }
}
