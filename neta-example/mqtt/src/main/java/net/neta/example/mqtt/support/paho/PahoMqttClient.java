/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support.paho;
import java.net.InetSocketAddress;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/** 用 Paho 以 MQTT 3.1.1 连接示例 Broker。 */
final class PahoMqttClient {
    private PahoMqttClient() {
    }

    static MqttClient connect(InetSocketAddress broker, String clientId) throws Exception {
        var client = new MqttClient("tcp://" + broker.getHostString() + ":" + broker.getPort(), clientId, new MemoryPersistence());
        var options = new MqttConnectOptions();
        options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
        options.setConnectionTimeout(5);
        client.setTimeToWait(5000);
        try {
            client.connect(options);
            return client;
        } catch (Exception e) {
            disconnect(client);
            throw e;
        }
    }

    private static void disconnect(MqttClient client) throws Exception {
        try (client) {
            if (client.isConnected()) {
                client.disconnect();
            }
        }
    }
}
