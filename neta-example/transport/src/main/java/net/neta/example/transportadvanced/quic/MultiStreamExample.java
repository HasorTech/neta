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
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一连接开两条双向流。A 只发半行，等 B 得到完整回复后，再补完 A 的行。
 *
 * <pre>{@code
 * A -> "1"   -> lines A [1]
 * B -> "2\n" -> lines B [2]  -> reply "2"
 * A -> "3\n" -> lines A [13] -> reply "13"
 * }</pre>
 */
public class MultiStreamExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = startServer(server);
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), initializer(), config(false));

            QuicStreamChannel a = connection.newBidiStreamSync();
            QuicStreamChannel b = connection.newBidiStreamSync();
            var replies = new LinkedBlockingQueue<String>();
            a.subscribe(PlayLoad::isInbound, payload -> replies.offer("A=" + payload.getData()));
            b.subscribe(PlayLoad::isInbound, payload -> replies.offer("B=" + payload.getData()));

            // 两条流使用同样的装配，但每条流各自保存未完成的行。
            a.sendData("1").get(5, TimeUnit.SECONDS);
            b.sendData("2\n").get(5, TimeUnit.SECONDS);
            expect("B=2", replies.poll(5, TimeUnit.SECONDS));

            a.sendData("3\n").get(5, TimeUnit.SECONDS);
            expect("A=13", replies.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        server.subscribe(PlayLoad::isInbound, payload -> {
            if (payload.getData() instanceof String line) {
                QuicStreamChannel stream = (QuicStreamChannel) payload.getSource();
                System.out.printf("[服务端] stream %d 收到 %s%n", stream.getStreamId(), line);
                stream.sendData(line + "\n");
            }
        });
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config(true));
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            if (pip.getChannel() instanceof QuicStreamChannel) {
                pip.addLast("payload", new QuicMessageByteBufDuplex());
                pip.addLastDecoder("lines", new LineBasedFrameHandler(128));
                pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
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
