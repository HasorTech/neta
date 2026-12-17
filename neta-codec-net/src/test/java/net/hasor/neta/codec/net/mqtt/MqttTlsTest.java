/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class MqttTlsTest {
    @Test
    void emptyMqttQueueStillAllowsTlsToSendCloseNotify() throws Exception {
        var serverTls = serverTls();
        var clientTls = clientTls();
        ProtoInitializer pipeline = ctx -> {
            var tls = ctx.getChannel().isServer() ? serverTls : clientTls;
            ctx.addLast("tls", new SslDuplex(tls));
            ctx.addLast("mqtt", new MqttDuplex());
        };

        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                pipeline.config(ctx);
                ctx.addLast(new MiniBroker());
            }, TcpProvider.newConfig());
            var accepted = new LinkedBlockingQueue<SoChannel<?>>();
            listener.onAccept(accepted::add);
            var sender = client.connectSync(listener.getLocalAddr(), pipeline, TcpProvider.newConfig());
            var peer = accepted.poll(5, TimeUnit.SECONDS);
            assertNotNull(peer);
            MqttExchange.exchange(sender, MqttVersion.MQTT_5);

            assertCloseNotify(sender, peer);
        }
    }

    static void assertCloseNotify(SoChannel<?> client, SoChannel<?> server) throws Exception {
        var alerts = new LinkedBlockingQueue<String>();
        server.subscribeEvent(event -> event.getEvent().getData() instanceof SslCloseNotifyEvent, SubscribeMode.SYNC, event -> alerts.add("server"));
        client.subscribeEvent(event -> event.getEvent().getData() instanceof SslCloseNotifyEvent, SubscribeMode.SYNC, event -> alerts.add("client"));

        client.shutdownOutput().get(5, TimeUnit.SECONDS);
        assertEquals("server", alerts.poll(5, TimeUnit.SECONDS));
        server.shutdownOutput().get(5, TimeUnit.SECONDS);
        assertEquals("client", alerts.poll(5, TimeUnit.SECONDS));
    }

    static SslConfig serverTls() {
        var tls = new SslConfig();
        tls.setAuthType(SslAuthKeyType.PEM);
        tls.setPemCertChain("ssl/server.crt");
        tls.setPemPrivate("ssl/server.pem");
        return tls;
    }

    static SslConfig clientTls() throws Exception {
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var cert = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trust.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(cert)[0]);
        }

        var tls = new SslConfig();
        tls.setKeyStore(trust);
        tls.setPeerHost("localhost");
        tls.setSniHostName("localhost");
        tls.setEndpointAlgorithm("HTTPS");
        return tls;
    }
}
