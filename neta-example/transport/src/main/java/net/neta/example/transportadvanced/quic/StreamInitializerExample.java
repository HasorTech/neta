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
import net.hasor.neta.codec.FixedLengthFrameHandler;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 在父连接上为新流指定装配方法。双向流按行解码，单向流每两个字节组成一帧。
 *
 * <pre>{@code
 * connection --+--> bidi -> "ABCD\n" -> lines    -> ABCD
 *              +--> uni  -> "ABCD"   -> fixed(2) -> AB, CD
 * }</pre>
 */
public class StreamInitializerExample {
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

            QuicStreamChannel bidi = connection.newBidiStreamSync();
            bidi.sendData("ABCD\n").get(5, TimeUnit.SECONDS);
            expect("ABCD", inbox.poll(5, TimeUnit.SECONDS));

            QuicStreamChannel uni = connection.newUniStreamSync();
            uni.sendData("ABCD").get(5, TimeUnit.SECONDS);
            expect("AB", inbox.poll(5, TimeUnit.SECONDS));
            expect("CD", inbox.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config(true));
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            if (pip.getChannel() instanceof QuicChannel connection) {
                // 只影响后续创建的流，父连接不参加这些消息的编解码。
                connection.setStreamInitializer(child -> {
                    QuicStreamChannel stream = (QuicStreamChannel) child.getChannel();
                    child.addLast("payload", new QuicMessageByteBufDuplex());
                    if (stream.isBidi()) {
                        child.addLastDecoder("lines", new LineBasedFrameHandler(128));
                    } else {
                        child.addLastDecoder("pair", new FixedLengthFrameHandler(2));
                    }
                    child.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
                    System.out.printf("connection=%d stream=%d decoder=%s%n", connection.getChannelId(), stream.getStreamId(), stream.isBidi() ? "lines" : "pair");
                });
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
