/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 客户端发送 Q 并关闭输出，服务端观察到输入结束后才回复。原流仍可接收 R。
 *
 * <pre>{@code
 * client -- Q + FIN --> server
 * client <-- R -------- server
 * }</pre>
 */
public class StreamHalfCloseExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var requests = subscribe(server);
            var replies = subscribe(client);
            server.subscribeEvent(payload -> payload.getEvent().getEventType() == SoInputCloseEvent.class, payload -> {
                if (payload.getSource() instanceof QuicStreamChannel stream) {
                    System.out.println("服务端收到 FIN，回复流 " + stream.getStreamId());
                    stream.sendRawData(new byte[] { 'R' });
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config(true));
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), pip -> {
            }, config(false));

            QuicStreamChannel stream = connection.newBidiStreamSync();
            stream.sendRawData(new byte[] { 'Q' }).get(5, TimeUnit.SECONDS);
            stream.shutdownOutput().get(5, TimeUnit.SECONDS);
            String request = requests.poll(5, TimeUnit.SECONDS);
            String reply = replies.poll(5, TimeUnit.SECONDS);
            System.out.printf("客户端输出关闭=%s，收到 %s%n", stream.isOutputClosed(), reply);
            if (!stream.isOutputClosed() || !StringUtils.equals("Q", request) || !StringUtils.equals("R", reply)) {
                throw new IOException("半关闭后的收发结果不符");
            }
        }
    }

    private static LinkedBlockingQueue<String> subscribe(NetManager neta) {
        var inbox = new LinkedBlockingQueue<String>();
        neta.subscribe(PlayLoad::isInbound, payload -> {
            if (payload.getData() instanceof QuicMessage message) {
                try {
                    ByteBuf data = message.content();
                    inbox.offer(data.readString(data.readableBytes(), StandardCharsets.US_ASCII));
                } finally {
                    message.release();
                }
            }
        });
        return inbox;
    }

    private static QuicSoConfig config(boolean server) throws Exception {
        QuicSoConfig config = QuicProvider.newConfig();
        SslConfig ssl = new SslConfig();
        ssl.setAppProtocol(new String[] { "neta-echo" });
        if (server) {
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            ssl.setAuthType(SslAuthKeyType.PEM);
            ssl.setPemCertChain("ssl/server.crt");
            ssl.setPemPrivate("ssl/server.pem");
        } else {
            KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
            trust.load(null, null);
            try (InputStream ca = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
                trust.setCertificateEntry("ca", SslUtils.toX509Certificates(ca)[0]);
            }
            ssl.setKeyStore(trust);
        }
        config.setSslConfig(ssl);
        return config;
    }
}
