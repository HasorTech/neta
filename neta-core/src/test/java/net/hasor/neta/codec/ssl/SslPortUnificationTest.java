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

public class SslPortUnificationTest extends SslRoutingTestSupport {
    @Test
    public void routing_portUnification_plaintext() throws Throwable {
        this.autoCloseNeta(neta -> {
            SslConfig sslConf = sslConfig();

            // Server: routing pipeline that detects TLS vs plaintext
            ProtoInitializer serverStack = createPortUnificationStack(sslConf);

            // Client: plain text (no SSL)
            ProtoInitializer clientStack = createPlainTextStack();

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

            // Client sends plaintext message
            client.sendData("Hello Plaintext Server\n");
            ThreadUtils.sleep(500);

            // Server should receive via plain branch
            assert !serverRcvData.isEmpty() : "Server should receive plaintext message";
            assert ObjectUtils.equals(serverRcvData.poll(), "Hello Plaintext Server") : "Message content mismatch";

            // Server responds
            server.sendData("Plaintext Response\n");
            ThreadUtils.sleep(500);

            assert !clientRcvData.isEmpty() : "Client should receive response";
            assert ObjectUtils.equals(clientRcvData.poll(), "Plaintext Response") : "Response content mismatch";
        });
    }

    @Test
    public void routing_portUnification_ssl() throws Throwable {
        this.autoCloseNeta(neta -> {
            SslConfig sslConf = sslConfig();

            // Server: routing pipeline that detects TLS vs plaintext
            ProtoInitializer serverStack = createPortUnificationStack(sslConf);

            // Client: SSL-enabled
            ProtoInitializer clientStack = createProtoStack(sslConf);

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

            // Wait for SSL handshake
            ThreadUtils.sleep(1000);

            // Client sends encrypted message
            client.sendData("Hello SSL Server\n");
            ThreadUtils.sleep(500);

            assert !serverRcvData.isEmpty() : "Server should receive decrypted message via TLS branch";
            assert ObjectUtils.equals(serverRcvData.poll(), "Hello SSL Server") : "Decrypted message mismatch";

            // Server responds
            server.sendData("SSL Response\n");
            ThreadUtils.sleep(500);

            assert !clientRcvData.isEmpty() : "Client should receive encrypted response";
            assert ObjectUtils.equals(clientRcvData.poll(), "SSL Response") : "Response content mismatch";
        });
    }

    @Test
    public void routing_portUnification_plus_alpn() throws Throwable {
        this.autoCloseNeta(neta -> {
            List<String> h2Events = new ArrayList<>();
            List<String> http11Events = new ArrayList<>();

            SslConfig serverConf = sslConfig();
            serverConf.setAppProtocol(new String[] { "http/2", "http/1.1" });
            serverConf.setAppProtocolSelector((channel, protocols) -> "http/2");

            SslConfig clientConf = sslConfig();
            clientConf.setAppProtocol(new String[] { "http/2", "http/1.1" });

            // Server: first-byte routing → SSL → ALPN routing
            ProtoInitializer serverStack = createFullStack(serverConf, h2Events, http11Events);

            // Client: SSL with ALPN
            ProtoInitializer clientStack = createProtoStack(clientConf);

            VrtSoConfig config = VrtSoConfig.asDefault();
            config.setAsynchronous(false);

            VrtSocketAddress vrtAddr = new VrtSocketAddress(0, true);
            VrtListen listen = (VrtListen) neta.bind(vrtAddr, serverStack, config);
            VrtChannel client = (VrtChannel) neta.connectSync(vrtAddr, clientStack, config);
            VrtChannel server = (VrtChannel) neta.findChannel(3);
            listen.waitAnyAccept();

            Queue<Object> serverRcvData = new ArrayDeque<>();
            server.subscribe(PlayLoad::isInbound, d -> serverRcvData.offer(d.getData()));

            ThreadUtils.sleep(1000);

            SslContext serverSSL = server.findProtoContextByPath(SslContext.class, "router", "tls");
            assert StringUtils.equals("http/2", serverSSL.getApplicationProtocol()) : "Server should negotiate http/2 via ALPN";

            client.sendData("combined test\n");
            ThreadUtils.sleep(500);

            assert !serverRcvData.isEmpty() : "Server should receive http/2-tagged data";
            String received = (String) serverRcvData.poll();
            assert StringUtils.equals(received, "[http/2]combined test") : "Should be tagged by http/2 handler, got: " + received;

            assert h2Events.contains("message") : "http/2 handler should process";
            assert !http11Events.contains("message") : "http/1.1 handler should not process";
        });
    }
}
