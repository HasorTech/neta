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
 * 服务端收到 A 的第一行后请求对方停止发送。客户端在发送方向收到异常，B 仍可通信。
 *
 * <pre>{@code
 * A -- "first\n" -----> server
 * A <-- STOP_SENDING -- server
 * B -- "ok\n" --------> echo
 * }</pre>
 */
public class StopSendingExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = startServer(server);
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), initializer(), config(false));

            QuicStreamChannel a = connection.newBidiStreamSync();
            QuicStreamChannel b = connection.newBidiStreamSync();
            var errors = new LinkedBlockingQueue<QuicStopSendingException>();
            a.subscribe(PlayLoad::isOutbound, payload -> {
                if (payload.getError() instanceof QuicStopSendingException stop) {
                    errors.offer(stop);
                }
            });

            a.sendData("first\n").get(5, TimeUnit.SECONDS);
            QuicStopSendingException stop = errors.poll(5, TimeUnit.SECONDS);
            System.out.println("[客户端发送异常] " + stop);
            if (stop == null || stop.getStreamId() != a.getStreamId() || stop.getErrorCode() != 8) {
                throw new IOException("unexpected STOP_SENDING");
            }

            // 同一连接的另一条流仍可正常往返。
            var replies = new LinkedBlockingQueue<String>();
            b.subscribe(PlayLoad::isInbound, payload -> replies.offer((String) payload.getData()));
            b.sendData("ok\n").get(5, TimeUnit.SECONDS);
            expect("ok", replies.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        server.subscribe(PlayLoad::isInbound, payload -> {
            if (payload.getData() instanceof String line) {
                QuicStreamChannel stream = (QuicStreamChannel) payload.getSource();
                if (StringUtils.equals(line, "first")) {
                    System.out.println("[服务端] 请求停止发送 stream=" + stream.getStreamId());
                    stream.sendStop(8);
                } else {
                    stream.sendData(line + "\n");
                }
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
