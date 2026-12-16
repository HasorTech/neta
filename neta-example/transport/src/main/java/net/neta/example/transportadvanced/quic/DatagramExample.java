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
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/**
 * 双方协商 DATAGRAM 后发送一条位置更新。数据报有独立的通道，没有流 ID，传输不保证送达。
 *
 * <pre>{@code
 * client -> DATAGRAM(pos=7) -> server
 * }</pre>
 */
public class DatagramExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof String text) {
                    inbox.offer(text);
                }
            });
            NetListen listener = startServer(server);
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), initializer(), config(false));

            if (!connection.isSupportDatagram()) {
                throw new IOException("DATAGRAM 未协商成功");
            }
            System.out.println("协商上限=" + connection.getDatagramFrameSize());
            QuicDatagramChannel datagrams = connection.openDatagramChannel().get(5, TimeUnit.SECONDS);
            ByteBuf bytes = ByteBuf.wrap("pos=7".getBytes(StandardCharsets.UTF_8));
            datagrams.sendData(QuicDatagramMessage.of(bytes)).get(5, TimeUnit.SECONDS);
            expect("pos=7", inbox.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config(true));
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            if (pip.getChannel() instanceof QuicDatagramChannel) {
                ProtoHelper.typed(QuicDatagramMessage.class, QuicDatagramMessage.class)//
                        .<String>nextDecoder("text", (context, source, target) -> {
                            while (source.hasMore() && target.hasSlot()) {
                                QuicDatagramMessage message = source.peekMessage();
                                ByteBuf bytes = message.content();
                                target.offerMessage(bytes.readString(bytes.readableBytes(), StandardCharsets.UTF_8));
                                source.skipMessage(1);
                            }
                            return ProtoStatus.Next;
                        }).config(pip);
            }
        };
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static QuicSoConfig config(boolean server) throws Exception {
        QuicSoConfig config = QuicProvider.newConfig();
        config.setTpInitialDatagramFrameMaxData(1200);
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
