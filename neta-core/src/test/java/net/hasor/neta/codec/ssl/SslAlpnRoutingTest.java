/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import net.hasor.cobble.ObjectUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtListen;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class SslAlpnRoutingTest extends SslRoutingTestSupport {
    @Test
    public void routing_alpn_h2Selected() throws Throwable {
        this.autoCloseNeta(neta -> {
            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            serverConf.setAppProtocolSelector((channel, protocols) -> {
                // Server prefers http/2
                if (protocols.contains("http/2")) {
                    return "http/2";
                }
                return protocols.get(0);
            });

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, createProtoStack(serverConf), config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, createProtoStack(clientConf), config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            ThreadUtils.sleep(1000);

            SslContext serverSSL = server.findProtoContext(SslContext.class);
            SslContext clientSSL = client.findProtoContext(SslContext.class);

            assert StringUtils.equals("http/2", serverSSL.getApplicationProtocol()) : "Server ALPN should be http/2, got: " + serverSSL.getApplicationProtocol();
            assert StringUtils.equals("http/2", clientSSL.getApplicationProtocol()) : "Client ALPN should be http/2, got: " + clientSSL.getApplicationProtocol();
        });
    }

    @Test
    public void routing_alpn_http11Fallback() throws Throwable {
        this.autoCloseNeta(neta -> {
            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            serverConf.setAppProtocolSelector((channel, protocols) -> {
                // Server only supports http/1.1
                return "http/1.1";
            });

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, createProtoStack(serverConf), config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, createProtoStack(clientConf), config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            ThreadUtils.sleep(1000);

            SslContext serverSSL = server.findProtoContext(SslContext.class);
            SslContext clientSSL = client.findProtoContext(SslContext.class);

            assert StringUtils.equals("http/1.1", serverSSL.getApplicationProtocol()) : "Server ALPN should be http/1.1, got: " + serverSSL.getApplicationProtocol();
            assert StringUtils.equals("http/1.1", clientSSL.getApplicationProtocol()) : "Client ALPN should be http/1.1, got: " + clientSSL.getApplicationProtocol();
        });
    }

    @Test
    public void routing_alpn_withSubPipeline() throws Throwable {
        this.autoCloseNeta(neta -> {
            List<String> h2Events = new ArrayList<>();
            List<String> http11Events = new ArrayList<>();

            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            serverConf.setAppProtocolSelector((channel, protocols) -> "http/2");

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });

            // Server: SSL → ALPN-based routing
            ProtoInitializer serverStack = createAlpnRoutingStack(serverConf, h2Events, http11Events);

            // Client: standard SSL
            ProtoInitializer clientStack = createProtoStack(clientConf);

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverStack, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientStack, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();

            Queue<Object> serverRcvData = new ArrayDeque<>();
            Queue<Object> clientRcvData = new ArrayDeque<>();
            server.subscribe(PlayLoad::isInbound, d -> serverRcvData.offer(d.getData()));
            client.subscribe(PlayLoad::isInbound, d -> clientRcvData.offer(d.getData()));

            // Wait for SSL handshake + ALPN negotiation
            ThreadUtils.sleep(1000);

            // ALPN should have selected "h2"
            SslContext serverSSL = server.findProtoContext(SslContext.class);
            assert StringUtils.equals("http/2", serverSSL.getApplicationProtocol()) : "Server ALPN should be http/2";

            // Send data through the h2-routed branch
            client.sendData("http/2 request\n");
            ThreadUtils.sleep(500);

            // h2 branch handler should have processed the message
            assert !serverRcvData.isEmpty() : "Server should receive data via http/2 branch";
            String received = (String) serverRcvData.poll();
            assert StringUtils.equals(received, "[http/2]http/2 request") : "http/2 branch should tag message, got: " + received;

            // h2 events should record processing; http/1.1 should not
            assert h2Events.contains("message") : "http/2 handler should have processed message";
            assert !http11Events.contains("message") : "http/1.1 handler should NOT have processed message";
        });
    }

    @Test
    public void routing_alpn_http11Branch() throws Throwable {
        this.autoCloseNeta(neta -> {
            List<String> h2Events = new ArrayList<>();
            List<String> http11Events = new ArrayList<>();

            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            serverConf.setAppProtocolSelector((channel, protocols) -> "http/1.1");

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });

            ProtoInitializer serverStack = createAlpnRoutingStack(serverConf, h2Events, http11Events);
            ProtoInitializer clientStack = createProtoStack(clientConf);

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverStack, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientStack, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();

            Queue<Object> serverRcvData = new ArrayDeque<>();
            Queue<Object> clientRcvData = new ArrayDeque<>();
            server.subscribe(PlayLoad::isInbound, d -> serverRcvData.offer(d.getData()));
            client.subscribe(PlayLoad::isInbound, d -> clientRcvData.offer(d.getData()));

            ThreadUtils.sleep(1000);

            SslContext serverSSL = server.findProtoContext(SslContext.class);
            assert StringUtils.equals("http/1.1", serverSSL.getApplicationProtocol()) : "Server ALPN should be http/1.1";

            client.sendData("http/1.1 request\n");
            ThreadUtils.sleep(500);

            assert !serverRcvData.isEmpty() : "Server should receive data via http/1.1 branch";
            String received = (String) serverRcvData.poll();
            assert StringUtils.equals(received, "[http/1.1]http/1.1 request") : "http/1.1 branch should tag message, got: " + received;

            assert http11Events.contains("message") : "http/1.1 handler should have processed message";
            assert !h2Events.contains("message") : "http/2 handler should NOT have processed message";
        });
    }

    @Test
    public void routing_alpn_singleProtocol() throws Throwable {
        this.autoCloseNeta(neta -> {
            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2" });
            serverConf.setAppProtocolSelector((channel, protocols) -> {
                assert protocols.contains("http/2");
                return "http/2";
            });

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2" });

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, createProtoStack(serverConf), config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, createProtoStack(clientConf), config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();
            ThreadUtils.sleep(1000);

            SslContext serverSSL = server.findProtoContext(SslContext.class);
            SslContext clientSSL = client.findProtoContext(SslContext.class);

            assert StringUtils.equals("http/2", serverSSL.getApplicationProtocol()) : "Server should negotiate http/2";
            assert StringUtils.equals("http/2", clientSSL.getApplicationProtocol()) : "Client should negotiate http/2";

            // Verify data exchange still works
            Queue<Object> serverRcvData = new ArrayDeque<>();
            server.subscribe(PlayLoad::isInbound, d -> serverRcvData.offer(d.getData()));
            client.sendData("single protocol test\n");
            ThreadUtils.sleep(500);
            assert ObjectUtils.equals(serverRcvData.poll(), "single protocol test");
        });
    }
}
