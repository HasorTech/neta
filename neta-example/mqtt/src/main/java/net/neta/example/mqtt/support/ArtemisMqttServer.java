/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support;
import java.net.InetSocketAddress;
import org.apache.activemq.artemis.api.core.SimpleString;
import org.apache.activemq.artemis.core.config.impl.ConfigurationImpl;
import org.apache.activemq.artemis.core.server.ActiveMQServer;
import org.apache.activemq.artemis.core.server.ActiveMQServers;
import org.apache.activemq.artemis.core.settings.impl.AddressSettings;

/** 三组 SDK 互通示例共用的本地 MQTT Broker。只监听回环地址，不持久化消息。 */
public final class ArtemisMqttServer implements AutoCloseable {
    private final ActiveMQServer server;

    private ArtemisMqttServer(ActiveMQServer server) {
        this.server = server;
    }

    public static ArtemisMqttServer start() throws Exception {
        var config = new ConfigurationImpl();
        config.setPersistenceEnabled(false);
        config.setSecurityEnabled(false);
        config.setJMXManagementEnabled(false);
        config.addAddressSetting("#", new AddressSettings().setDeadLetterAddress(SimpleString.of("DLQ")).setExpiryAddress(SimpleString.of("ExpiryQueue")));
        config.addAcceptorConfiguration("mqtt", "tcp://127.0.0.1:0?protocols=MQTT");

        var server = ActiveMQServers.newActiveMQServer(config);
        try {
            server.start();
            return new ArtemisMqttServer(server);
        } catch (Exception e) {
            server.stop();
            throw e;
        }
    }

    public InetSocketAddress getAddress() {
        var acceptor = this.server.getRemotingService().getAcceptor("mqtt");
        return new InetSocketAddress("127.0.0.1", acceptor.getActualPort());
    }

    @Override
    public void close() throws Exception {
        this.server.stop();
    }
}
